use crate::closed;
use crate::edge::fanout::Fanout;
use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::graph::{self, Add, Closeable, Edge, Get, In, Multiplicity, Out, Outputs};
use crate::message::Message;
use crate::node::bifurcation::Sides;
use crate::node::bifurcation::routine::BifurcationRoutine;
use crate::node::bifurcation::work::BifurcationBuilder;
use crate::node::routine::{Flush as _, Send as _};
use crate::node::work::Incoming;
use crate::node::{bifurcation, routine};
use crate::signal::Origin;
use crate::thread::{ThreadId, Threaded};
use crate::work::{DynSink, Workable, work_each};
use core::any::type_name;
use core::marker::PhantomData;

/// The types a [Bifurcation] is built from. Bounds on them live here once, so impls take a single
/// `T: Types`. That `Routine` is a [BifurcationRoutine] is asked where a bifurcation is made and
/// where it runs: here, one type that isn't would be an error everywhere the bifurcation is named.
pub trait Types {
    type In: Send;
    type Left: Clone + Send;
    type Right: Clone + Send;
    type Signal: Origin + Clone + Send + Sync;
    type ThreadId: ThreadId;
    type Routine;
}

/// [Types] from its parts, so [Bifurcation::of] infers them from the routine and the wiring.
pub struct BifurcationConstraint<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>(
    PhantomData<
        fn() -> (
            InType,
            LeftType,
            RightType,
            SignalType,
            ThreadIdType,
            RoutineType,
        ),
    >,
);

impl<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType> Types
    for BifurcationConstraint<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>
where
    InType: Send,
    LeftType: Clone + Send,
    RightType: Clone + Send,
    SignalType: Origin + Clone + Send + Sync,
    ThreadIdType: ThreadId,
{
    type In = InType;
    type Left = LeftType;
    type Right = RightType;
    type Signal = SignalType;
    type ThreadId = ThreadIdType;
    type Routine = RoutineType;
}

/// Output edges by side. Each side holds its own refused message; a side suspended on `Full`
/// doesn't stop the other from delivering what the routine already made for it.
pub type Fanouts<'params, T> = Sides<
    Fanout<Box<DynSink<'params, Message<<T as Types>::Left, <T as Types>::Signal>>>>,
    Fanout<Box<DynSink<'params, Message<<T as Types>::Right, <T as Types>::Signal>>>>,
>;

/// A Flush or Marker per side, held until that side's routine outputs are out.
pub(super) type Pending<T> = Sides<
    Option<Message<<T as Types>::Left, <T as Types>::Signal>>,
    Option<Message<<T as Types>::Right, <T as Types>::Signal>>,
>;

/// A work node with one input and two outputs.
///
/// Own it from one side: `router.at::<Left>().via(child)?`. For signals that follow data,
/// borrow instead:
///
/// ```ignore
/// router.at_mut::<Left>().pushes(&child)?;
/// child.schedules(router)?;
/// ```
#[must_use = "a node does nothing until owned (`via` / `schedules`) or added to a thread"]
pub struct Bifurcation<'params, T: Types> {
    /// The coroutine of this node.
    pub routine: T::Routine,

    /// Upstream workables.
    pub workers: Vec<Box<dyn Workable<ThreadId = T::ThreadId> + 'params>>,

    /// Output edges, grouped by side.
    pub outputs: Fanouts<'params, T>,

    /// Input edge.
    pub input: Receiver<Message<T::In, T::Signal>>,

    /// Per side: a Flush or Marker held until that side's routine outputs are out.
    pub(super) pending: Pending<T>,
}

impl<T: Types> graph::Node for Bifurcation<'_, T> {}

impl<T: Types> Threaded for Bifurcation<'_, T> {
    type ThreadId = T::ThreadId;
}

impl<T: Types> Edge<In> for Bifurcation<'_, T> {
    type Message = Message<T::In, T::Signal>;
}

impl<T: Types> Edge<Out<bifurcation::Left>> for Bifurcation<'_, T> {
    type Message = Message<T::Left, T::Signal>;
}

impl<T: Types> Edge<Out<bifurcation::Right>> for Bifurcation<'_, T> {
    type Message = Message<T::Right, T::Signal>;
}

impl<T> Workable for Bifurcation<'_, T>
where
    T: Types<Routine: BifurcationRoutine<T::In, T::Left, T::Right>>,
{
    /// At most one message per side per round: each side finishes its suspended push, else
    /// pushes its next routine output or pending signal. Input is taken only once both sides
    /// are idle, so a suspended side stops input and the routine's buffer holds the rest.
    fn work(&mut self) -> Result<(), Error> {
        let Bifurcation {
            routine,
            workers,
            outputs,
            input,
            pending,
        } = self;

        loop {
            let left = side_round(
                routine,
                &mut outputs.left,
                &mut pending.left,
                bifurcation::Left {},
            )?;
            let right = side_round(
                routine,
                &mut outputs.right,
                &mut pending.right,
                bifurcation::Right {},
            )?;
            if left || right {
                return Ok(());
            }

            // Both sides idle: nothing held, nothing left in the routine, no signal owed.
            match next_input::<T>(workers, input)? {
                Incoming::Message(message) => accept::<T>(routine, pending, message)?,
                Incoming::Closed => {
                    // Close the outputs too, so children see it. Other errors, the routine's
                    // `Closed` included, leave them to close on drop.
                    let _ = outputs.left.close();
                    let _ = outputs.right.close();
                    return Err(closed!());
                }
            }
        }
    }
}

impl<'params, InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>
    Bifurcation<
        'params,
        BifurcationConstraint<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>,
    >
where
    InType: Send,
    LeftType: Clone + Send,
    RightType: Clone + Send,
    SignalType: Origin + Clone + Send + Sync,
    ThreadIdType: ThreadId,
    RoutineType: BifurcationRoutine<InType, LeftType, RightType>,
{
    pub fn of(routine: RoutineType) -> Self {
        Self::builder().build(routine)
    }

    /// Options for a bifurcation, such as [BifurcationBuilder::bounded]; finish with
    /// [BifurcationBuilder::build].
    pub fn builder() -> BifurcationBuilder<
        'params,
        BifurcationConstraint<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>,
    > {
        BifurcationBuilder::new()
    }
}

/// One side's part of a round: finish its suspended push, else push its next routine output,
/// else its pending signal (so a signal goes out behind that side's outputs). True if the side
/// was busy, false if idle. The side is passed by value so the routine's `Next` impl for it is
/// inferred.
fn side_round<OutType, Side, SignalType, RoutineType>(
    routine: &mut RoutineType,
    outputs: &mut Fanout<Box<DynSink<'_, Message<OutType, SignalType>>>>,
    pending: &mut Option<Message<OutType, SignalType>>,
    _side: Side,
) -> Result<bool, Error>
where
    OutType: Clone,
    Side: Multiplicity,
    SignalType: Origin + Clone,
    RoutineType: routine::Next<OutType, Side>,
{
    let Some(ready) = outputs.ready() else {
        // Busy even when the resume completes: taking input now could block after a push.
        let _ = outputs.resume(type_name::<RoutineType>())?;
        return Ok(true);
    };
    let Some(message) = routine
        .next()?
        .map(Message::Data)
        .or_else(|| pending.take())
    else {
        return Ok(false);
    };
    // A refused message stays in the fan-out; the next round resumes it.
    let _ = ready.push(message)?;
    Ok(true)
}

/// The next input message, working parents while the input is empty. Parents are scheduled
/// only once input polled empty, so a parent refused by this input always finds progress
/// (`Full`) when re-entered.
fn next_input<T: Types>(
    workers: &mut Vec<Box<dyn Workable<ThreadId = T::ThreadId> + '_>>,
    input: &Receiver<Message<T::In, T::Signal>>,
) -> Result<Incoming<Message<T::In, T::Signal>>, Error> {
    loop {
        match input.poll() {
            Ok(Some(message)) => return Ok(Incoming::Message(message)),
            Ok(None) => {
                // No parents left: block on the edge. Closed once it can never fill.
                if workers.is_empty() {
                    match input.wait_front() {
                        Err(error) if error.is_closed() => {
                            return Ok(Incoming::Closed);
                        }
                        waited => waited?,
                    }
                }
                // Work each parent once, dropping finished ones. The edge closes itself once
                // every producer is gone.
                work_each(workers)?;
            }
            Err(error) if error.is_closed() => return Ok(Incoming::Closed),
            Err(error) => return Err(error),
        }
    }
}

/// Take one input message: data goes to the routine, a signal is owed to both sides.
fn accept<T: Types<Routine: BifurcationRoutine<T::In, T::Left, T::Right>>>(
    routine: &mut T::Routine,
    pending: &mut Pending<T>,
    message: Message<T::In, T::Signal>,
) -> Result<(), Error> {
    match message {
        Message::Data(data) => routine.send(data)?,
        Message::Flush(origin) => {
            routine.flush()?;
            *pending = Sides {
                left: Some(Message::Flush(origin.clone())),
                right: Some(Message::Flush(origin)),
            };
        }
        Message::Marker(origin) => {
            *pending = Sides {
                left: Some(Message::Marker(origin.clone())),
                right: Some(Message::Marker(origin)),
            };
        }
    }
    Ok(())
}

/// Get a sink for this node's input edge.
impl<'params, ConnectionType, T: Types> Get<ConnectionType> for Bifurcation<'params, T>
where
    ConnectionType: ?Sized,
    Receiver<<Self as Edge<In>>::Message>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input)
    }
}

impl<'params, T: Types> Add<<Self as Outputs<bifurcation::Left>>::Sink, bifurcation::Left>
    for Bifurcation<'params, T>
{
    fn add(
        &mut self,
        closeable: Box<<Self as Outputs<bifurcation::Left>>::Sink>,
    ) -> Result<(), Error> {
        self.outputs.left.add(closeable);
        Ok(())
    }
}

impl<'params, T: Types> Add<<Self as Outputs<bifurcation::Right>>::Sink, bifurcation::Right>
    for Bifurcation<'params, T>
{
    fn add(
        &mut self,
        closeable: Box<<Self as Outputs<bifurcation::Right>>::Sink>,
    ) -> Result<(), Error> {
        self.outputs.right.add(closeable);
        Ok(())
    }
}

impl<'params, T: Types> Outputs<bifurcation::Left> for Bifurcation<'params, T> {
    type Sink = DynSink<'params, Self::Message>;
}

impl<'params, T: Types> Outputs<bifurcation::Right> for Bifurcation<'params, T> {
    type Sink = DynSink<'params, Self::Message>;
}

impl<'params, T: Types> Add<dyn Workable<ThreadId = T::ThreadId> + 'params>
    for Bifurcation<'params, T>
{
    fn add(
        &mut self,
        workable: Box<dyn Workable<ThreadId = T::ThreadId> + 'params>,
    ) -> Result<(), Error> {
        self.workers.push(workable);
        Ok(())
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::Pushable;
    use crate::closed;
    use crate::edge::sync::tests::{join_within, wait_until};
    use crate::error::ErrorKind;
    use crate::graph::Closeable;
    use crate::node::bifurcation::routine::tests::{HoldBifurcation, MockBifurcation};
    use crate::tests::support::{DEADLINE, deadline};
    use crate::work::Writer;
    use crate::{At, DefaultThread, Tees, Trackable, Writes};
    use alloc::sync::Arc;
    use core::num::NonZeroUsize;
    use core::sync::atomic::{AtomicUsize, Ordering};
    use std::thread;

    type TestSignal = Trackable<&'static str>;
    type Hold = Bifurcation<
        'static,
        BifurcationConstraint<usize, usize, usize, TestSignal, DefaultThread, HoldBifurcation>,
    >;
    type Edge = Box<DynSink<'static, Message<usize>>>;

    fn receiver(bound: Option<NonZeroUsize>) -> Receiver<Message<usize>> {
        match bound {
            Some(bound) => Receiver::bounded(bound),
            None => Receiver::new(),
        }
    }

    /// A hold bifurcation with one raw output edge per side (`None` is unbounded) and a writer
    /// into its input.
    fn wired(
        wait: usize,
        left: Option<NonZeroUsize>,
        right: Option<NonZeroUsize>,
    ) -> (
        Hold,
        Writer<'static, Message<usize>>,
        Receiver<Message<usize>>,
        Receiver<Message<usize>>,
    ) {
        let mut bifurcation: Hold = Bifurcation::of(HoldBifurcation::new(wait));
        let (left, right) = (receiver(left), receiver(right));
        let left_edge: Edge = Box::new(left.sender());
        let right_edge: Edge = Box::new(right.sender());
        Add::add(&mut bifurcation.at_mut::<bifurcation::Left>(), left_edge).unwrap();
        Add::add(&mut bifurcation.at_mut::<bifurcation::Right>(), right_edge).unwrap();
        let writer = bifurcation.writer().unwrap();
        (bifurcation, writer, left, right)
    }

    fn drain(receiver: &Receiver<Message<usize>>) -> Vec<Message<usize>> {
        core::iter::from_fn(|| receiver.poll().unwrap()).collect()
    }

    #[test]
    fn marker_goes_out_behind_each_sides_outputs() {
        let (mut bifurcation, mut writer, left, right) = wired(2, None, None);
        writer.push(Message::Data(1)).unwrap();
        writer.push(Message::Data(2)).unwrap();
        writer.push(Message::Marker("m".into())).unwrap();
        // Closed, so a round that finds the input empty fails instead of waiting.
        writer.close().unwrap();

        for _ in 0..3 {
            bifurcation.work().unwrap();
        }
        let expected = vec![
            Message::Data(1),
            Message::Data(2),
            Message::Marker("m".into()),
        ];
        assert_eq!(drain(&left), expected);
        assert_eq!(drain(&right), expected);
    }

    /// A parent that only counts how often it is worked.
    struct Counted(Arc<AtomicUsize>);

    impl graph::Node for Counted {}

    impl Threaded for Counted {
        type ThreadId = DefaultThread;
    }

    impl Workable for Counted {
        fn work(&mut self) -> Result<(), Error> {
            self.0.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }
    }

    #[test]
    fn own_input_goes_out_before_parents_are_worked() {
        let (mut bifurcation, mut writer, left, _right) = wired(1, None, None);
        let calls = Arc::new(AtomicUsize::new(0));
        Add::<dyn Workable<ThreadId = DefaultThread>>::add(
            &mut bifurcation,
            Box::new(Counted(calls.clone())),
        )
        .unwrap();
        writer.push(Message::Data(1)).unwrap();

        bifurcation.work().unwrap();
        assert_eq!(left.poll().unwrap(), Some(Message::Data(1)));
        assert_eq!(calls.load(Ordering::Relaxed), 0);
    }

    #[test]
    fn flush_goes_out_after_everything_it_released_on_each_side() {
        let (mut bifurcation, mut writer, left, right) = wired(10, None, None);
        writer.push(Message::Data(1)).unwrap();
        writer.push(Message::Data(2)).unwrap();
        writer.push(Message::Flush("f".into())).unwrap();
        // Closed, so a round that finds the input empty fails instead of waiting.
        writer.close().unwrap();

        for _ in 0..3 {
            bifurcation.work().unwrap();
        }
        // The flush releases both held messages; on each side the Flush comes after them.
        let expected = vec![
            Message::Data(1),
            Message::Data(2),
            Message::Flush("f".into()),
        ];
        assert_eq!(drain(&left), expected);
        assert_eq!(drain(&right), expected);
    }

    #[test]
    fn suspended_side_stops_input_while_the_other_drains() {
        // Holds 3 inputs, then releases them to both sides; left holds at most one.
        let (mut bifurcation, mut writer, left, right) = wired(3, NonZeroUsize::new(1), None);
        let refill = left.sender();
        for value in 1..=4 {
            writer.push(Message::Data(value)).unwrap();
        }

        bifurcation.work().unwrap(); // left 1, right 1
        bifurcation.work().unwrap(); // left 2 refused (`Full`), right 2
        assert_eq!(bifurcation.outputs.left.suspended(), Some(0));

        // Left drains but is refilled: `Full` again, so left stays suspended without blocking.
        assert_eq!(left.poll().unwrap(), Some(Message::Data(1)));
        refill.push_back(Message::Data(99)).unwrap();
        bifurcation.work().unwrap();
        assert_eq!(bifurcation.outputs.left.suspended(), Some(0));

        // Right still got what the routine had already made for it.
        assert_eq!(
            drain(&right),
            vec![Message::Data(1), Message::Data(2), Message::Data(3)]
        );
        // But no new input was taken while left is stuck.
        assert_eq!(bifurcation.input.len().unwrap(), 1);
    }

    #[test]
    fn each_side_sends_the_flush_behind_its_own_outputs() {
        let (mut bifurcation, mut writer, left, right) = wired(10, NonZeroUsize::new(1), None);
        let refill = left.sender();
        writer.push(Message::Data(1)).unwrap();
        writer.push(Message::Data(2)).unwrap();
        writer.push(Message::Flush("f".into())).unwrap();
        // Closed, so a round that finds the input empty fails instead of waiting.
        writer.close().unwrap();

        bifurcation.work().unwrap(); // left 1, right 1
        bifurcation.work().unwrap(); // left 2 refused, right 2
        assert_eq!(left.poll().unwrap(), Some(Message::Data(1)));
        refill.push_back(Message::Data(99)).unwrap();
        bifurcation.work().unwrap(); // left 2 refused again, right Flush

        // Right is done while left still owes 2 and the Flush.
        assert_eq!(
            drain(&right),
            vec![
                Message::Data(1),
                Message::Data(2),
                Message::Flush("f".into())
            ]
        );
        assert_eq!(left.poll().unwrap(), Some(Message::Data(99)));
        bifurcation.work().unwrap(); // left 2
        assert_eq!(left.poll().unwrap(), Some(Message::Data(2)));
        bifurcation.work().unwrap(); // left Flush
        assert_eq!(left.poll().unwrap(), Some(Message::Flush("f".into())));
    }

    #[test]
    fn full_side_path_yields_once_then_blocks_until_a_pop() {
        let (mut bifurcation, mut writer, left, _right) = wired(1, NonZeroUsize::new(1), None);
        for value in 0..3 {
            writer.push(Message::Data(value)).unwrap();
        }

        bifurcation.work().unwrap();
        // Refused with `Full`: the bifurcation yields instead of blocking.
        bifurcation.work().unwrap();
        assert_eq!(bifurcation.outputs.left.suspended(), Some(0));

        // Nothing popped since: `Stuck`, so this round blocks until the consumer pops.
        let working = thread::spawn(move || bifurcation.work().map(|()| bifurcation));
        wait_until(|| left.producers_waiting() == 1);
        assert_eq!(left.poll().unwrap(), Some(Message::Data(0)));
        let bifurcation = join_within(working).unwrap();
        assert_eq!(bifurcation.outputs.left.suspended(), None);
        assert_eq!(left.poll().unwrap(), Some(Message::Data(1)));
    }

    #[test]
    fn run_bifurcation() {
        let mut bifur = Bifurcation::of(MockBifurcation::new());

        let mut writer = bifur.writer().unwrap();

        let mut left_reader = bifur.at_mut::<bifurcation::Left>().tee().unwrap();
        let mut right_reader = bifur.at_mut::<bifurcation::Right>().tee().unwrap();

        let mut workable: Box<dyn Workable<ThreadId = DefaultThread>> = Box::new(bifur);

        // Add one flush
        writer.push(Message::Data(1)).unwrap();
        writer.push(Message::Data(2)).unwrap();

        workable.work().unwrap();
        workable.work().unwrap();

        assert_eq!(left_reader.read().unwrap(), Message::Data(2));
        assert_eq!(left_reader.read().unwrap(), Message::Data(5));

        writer.push(Message::Flush("hi".into())).unwrap();
        workable.work().unwrap();

        assert_eq!(right_reader.read().unwrap(), Message::Data(3));
        assert_eq!(right_reader.read().unwrap(), Message::Data(7));

        // Now comes the flush
        assert!(matches!(right_reader.read().unwrap(), Message::Flush(_)));
        assert!(matches!(left_reader.read().unwrap(), Message::Flush(_)));

        writer.push(Message::Data(2)).unwrap();
        workable.work().unwrap();

        assert_eq!(left_reader.read().unwrap(), Message::Data(4));
        assert_eq!(right_reader.read().unwrap(), Message::Data(6));
    }

    #[test]
    fn close_propagates_through_push_when_input_closed() {
        let mut bifur = Bifurcation::<BifurcationConstraint<_, _, _, _, DefaultThread, _>>::of(
            MockBifurcation::new(),
        );

        let left_output = Receiver::<Message<usize>>::new();
        let right_output = Receiver::<Message<usize>>::new();

        Add::<DynSink<'static, Message<usize>>, bifurcation::Left>::add(
            &mut bifur,
            Box::new(left_output.sender()),
        )
        .unwrap();
        Add::<DynSink<'static, Message<usize>>, bifurcation::Right>::add(
            &mut bifur,
            Box::new(right_output.sender()),
        )
        .unwrap();

        bifur.input.close().unwrap();

        let result = bifur.work();
        assert!(matches!(result.unwrap_err().kind, ErrorKind::Closed));

        assert!(matches!(
            left_output.poll().unwrap_err().kind,
            ErrorKind::Closed
        ));
        assert!(matches!(
            right_output.poll().unwrap_err().kind,
            ErrorKind::Closed
        ));
    }

    #[test]
    fn close_propagates_through_work_chain() {
        let _deadline = deadline(DEADLINE);
        // Create a mock workable that returns Closed error
        struct ClosingWorkable;
        impl graph::Node for ClosingWorkable {}
        impl Threaded for ClosingWorkable {
            type ThreadId = DefaultThread;
        }

        impl Workable for ClosingWorkable {
            fn work(&mut self) -> Result<(), Error> {
                Err(closed!())
            }
        }

        let mut bifur = Bifurcation::of(MockBifurcation::new());

        // Add a workable that returns Closed
        Add::<dyn Workable<ThreadId = DefaultThread>>::add(&mut bifur, Box::new(ClosingWorkable))
            .unwrap();

        let left_output = Receiver::<Message<usize>>::new();
        let right_output = Receiver::<Message<usize>>::new();

        Add::<DynSink<'static, Message<usize>>, bifurcation::Left>::add(
            &mut bifur,
            Box::new(left_output.sender()),
        )
        .unwrap();
        Add::<DynSink<'static, Message<usize>>, bifurcation::Right>::add(
            &mut bifur,
            Box::new(right_output.sender()),
        )
        .unwrap();

        let result = bifur.work();
        assert!(matches!(result.unwrap_err().kind, ErrorKind::Closed));

        assert!(matches!(
            left_output.poll().unwrap_err().kind,
            ErrorKind::Closed
        ));
        assert!(matches!(
            right_output.poll().unwrap_err().kind,
            ErrorKind::Closed
        ));
    }
}
