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

/// All the types of a [Bifurcation] in one place, so that an impl can say `T: Types` and get the
/// bounds with it.
pub trait Types {
    type In: Send;
    type Left: Clone + Send;
    type Right: Clone + Send;
    type Signal: Origin + Clone + Send + Sync;
    type ThreadId: ThreadId;
    type Routine;
}

/// [Types] made of plain generics, so that the compiler can infer them.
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

/// The output edges of each side. A side holds its own refused message. The other side can go on
/// sending as long as the full edge is still being read, but once it is stuck the whole node blocks
/// on it.
pub type Fanouts<'params, T> = Sides<
    Fanout<Box<DynSink<'params, Message<<T as Types>::Left, <T as Types>::Signal>>>>,
    Fanout<Box<DynSink<'params, Message<<T as Types>::Right, <T as Types>::Signal>>>>,
>;

/// A Flush or Marker for each side, that waits until the routine has nothing more to send there.
pub(super) type Pending<T> = Sides<
    Option<Message<<T as Types>::Left, <T as Types>::Signal>>,
    Option<Message<<T as Types>::Right, <T as Types>::Signal>>,
>;

/// A work node with one input and two outputs. One of its consumers owns it and schedules it, the
/// other just gets pushed to:
///
/// ```ignore
/// router.at_mut(Right).pushes(&noise)?;
/// let speech = router.at(Left).via(speech)?;
/// ```
#[must_use = "a node does nothing until owned (`via` / `schedules`) or added to a thread"]
pub struct Bifurcation<'params, T: Types> {
    pub routine: T::Routine,

    /// Upstreams we schedule when our input is empty.
    pub workers: Vec<Box<dyn Workable<ThreadId = T::ThreadId> + 'params>>,

    pub outputs: Fanouts<'params, T>,

    pub input: Receiver<Message<T::In, T::Signal>>,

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
    /// Push at most one message out of each side. New input is only taken when neither side has
    /// anything left to send, so a slow side holds back the input.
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
                bifurcation::Left,
            )?;
            let right = side_round(
                routine,
                &mut outputs.right,
                &mut pending.right,
                bifurcation::Right,
            )?;
            if left || right {
                return Ok(());
            }

            // Neither side has anything left to send, not even a signal, so take new input.
            match next_input::<T>(workers, input)? {
                Incoming::Message(message) => accept::<T>(routine, pending, message)?,
                Incoming::Closed => {
                    // Close the outputs too, so that downstream sees it. On any other error, also a
                    // `Closed` from the routine, they close when the node is dropped.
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

    /// [Bifurcation::of] with options, as in
    /// `Bifurcation::builder().bounded(bound).build(routine)`.
    pub fn builder() -> BifurcationBuilder<
        'params,
        BifurcationConstraint<InType, LeftType, RightType, SignalType, ThreadIdType, RoutineType>,
    > {
        BifurcationBuilder::new()
    }
}

/// Push at most one message out of this side, a signal only after the data. `false` means there was
/// nothing to push.
///
/// `_side` only helps the compiler pick the right [routine::Next].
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
        // Even if this went through we stop here. We just pushed something, and going on to the
        // input could block before anyone gets to read it.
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
    // If it was refused it stays in the fan-out, and the next round goes on with it.
    let _ = ready.push(message)?;
    Ok(true)
}

/// The next input message. While there is none we work the upstreams.
///
/// They only run once the input is empty. So one that got stuck because the input was full always
/// has room when it runs again.
fn next_input<T: Types>(
    workers: &mut Vec<Box<dyn Workable<ThreadId = T::ThreadId> + '_>>,
    input: &Receiver<Message<T::In, T::Signal>>,
) -> Result<Incoming<Message<T::In, T::Signal>>, Error> {
    loop {
        match input.poll() {
            Ok(Some(message)) => return Ok(Incoming::Message(message)),
            Ok(None) => {
                // No upstreams left to run, so block on the edge. It is closed once nothing more
                // can arrive.
                if workers.is_empty() {
                    match input.wait_front() {
                        Err(error) if error.is_closed() => {
                            return Ok(Incoming::Closed);
                        }
                        waited => waited?,
                    }
                }
                // The edge closes itself when every producer is gone, so we don't have to check
                // whether our last upstream is.
                work_each(workers)?;
            }
            Err(error) if error.is_closed() => return Ok(Incoming::Closed),
            Err(error) => return Err(error),
        }
    }
}

/// Take one input message. Data goes to the routine, a signal waits until it can go out on both
/// sides.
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
    use crate::reader::Reader as _;
    use crate::tests::support::ends;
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
        Add::add(&mut bifurcation.at_mut(bifurcation::Left), left_edge).unwrap();
        Add::add(&mut bifurcation.at_mut(bifurcation::Right), right_edge).unwrap();
        let writer = bifurcation.writer().unwrap();
        (bifurcation, writer, left, right)
    }

    fn drain(receiver: &Receiver<Message<usize>>) -> Vec<Message<usize>> {
        core::iter::from_fn(|| receiver.poll().unwrap()).collect()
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
        ends(|| {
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
        })
    }

    /// [wired] with the left side bounded to one message, or the right. Gives the edge of that slow
    /// side and then that of the other one.
    fn one_side_slow(
        wait: usize,
        left: bool,
    ) -> (
        Hold,
        Writer<'static, Message<usize>>,
        Receiver<Message<usize>>,
        Receiver<Message<usize>>,
    ) {
        let one = NonZeroUsize::new(1);
        if left {
            return wired(wait, one, None);
        }
        let (bifurcation, writer, fast, slow) = wired(wait, None, one);
        (bifurcation, writer, slow, fast)
    }

    /// Which edge of the slow side holds a refused message.
    fn suspended(bifurcation: &Hold, left: bool) -> Option<usize> {
        match left {
            true => bifurcation.outputs.left.suspended(),
            false => bifurcation.outputs.right.suspended(),
        }
    }

    #[test]
    fn suspended_side_stops_input_while_the_other_drains() {
        ends(|| {
            for left in [true, false] {
                // Holds 3 inputs, then releases them to both sides; the slow one holds at most one.
                let (mut bifurcation, mut writer, slow, fast) = one_side_slow(3, left);
                let refill = slow.sender();
                for value in 1..=4 {
                    writer.push(Message::Data(value)).unwrap();
                }

                bifurcation.work().unwrap(); // slow 1, fast 1
                bifurcation.work().unwrap(); // slow 2 refused (`Full`), fast 2
                assert_eq!(suspended(&bifurcation, left), Some(0));

                // Slow drains but is refilled: `Full` again, so it stays suspended without blocking.
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(1)));
                refill.push_back(Message::Data(99)).unwrap();
                bifurcation.work().unwrap();
                assert_eq!(suspended(&bifurcation, left), Some(0));

                // Fast still got what the routine had already made for it.
                assert_eq!(
                    drain(&fast),
                    vec![Message::Data(1), Message::Data(2), Message::Data(3)]
                );
                // But no new input was taken while slow is stuck.
                assert_eq!(bifurcation.input.len().unwrap(), 1);
            }
        })
    }

    /// The side that is done has nothing left to push, but the round still ends once the other has
    /// pushed: going on to the input could block.
    #[test]
    fn each_side_sends_the_flush_behind_its_own_outputs() {
        ends(|| {
            for left in [true, false] {
                let (mut bifurcation, mut writer, slow, fast) = one_side_slow(10, left);
                let refill = slow.sender();
                writer.push(Message::Data(1)).unwrap();
                writer.push(Message::Data(2)).unwrap();
                writer.push(Message::Flush("f".into())).unwrap();
                // Closed, so a round that finds the input empty fails instead of waiting.
                writer.close().unwrap();

                bifurcation.work().unwrap(); // slow 1, fast 1
                bifurcation.work().unwrap(); // slow 2 refused, fast 2
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(1)));
                refill.push_back(Message::Data(99)).unwrap();
                bifurcation.work().unwrap(); // slow 2 refused again, fast Flush

                // Fast is done while slow still owes 2 and the Flush.
                assert_eq!(
                    drain(&fast),
                    vec![
                        Message::Data(1),
                        Message::Data(2),
                        Message::Flush("f".into())
                    ]
                );
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(99)));
                bifurcation.work().unwrap(); // slow 2
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(2)));
                bifurcation.work().unwrap(); // slow Flush
                assert_eq!(slow.poll().unwrap(), Some(Message::Flush("f".into())));
            }
        })
    }

    #[test]
    fn full_side_path_yields_once_then_blocks_until_a_pop() {
        ends(|| {
            for left in [true, false] {
                let (mut bifurcation, mut writer, slow, _fast) = one_side_slow(1, left);
                for value in 0..3 {
                    writer.push(Message::Data(value)).unwrap();
                }

                bifurcation.work().unwrap();
                // Refused with `Full`: the bifurcation yields instead of blocking.
                bifurcation.work().unwrap();
                assert_eq!(suspended(&bifurcation, left), Some(0));

                // Nothing popped since: `Stuck`, so this round blocks until the consumer pops.
                let working = thread::spawn(move || bifurcation.work().map(|()| bifurcation));
                wait_until(|| slow.producers_waiting() == 1);
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(0)));
                let bifurcation = join_within(working).unwrap();
                assert_eq!(suspended(&bifurcation, left), None);
                assert_eq!(slow.poll().unwrap(), Some(Message::Data(1)));
            }
        })
    }

    /// What goes to a side that nobody reads is dropped, and does not hold back the other side.
    #[test]
    fn a_side_with_no_reader_drops_its_output() {
        ends(|| {
            for left in [true, false] {
                let mut bifurcation: Hold = Bifurcation::of(HoldBifurcation::new(1));
                let mut writer = bifurcation.writer().unwrap();
                let mut reader = match left {
                    true => bifurcation.at_mut(bifurcation::Left).tee().unwrap(),
                    false => bifurcation.at_mut(bifurcation::Right).tee().unwrap(),
                };
                let messages = [
                    Message::Data(1),
                    Message::Marker("m".into()),
                    Message::Data(2),
                ];
                for message in &messages {
                    writer.push(message.clone()).unwrap();
                    bifurcation.work().unwrap();
                }
                for message in messages {
                    assert_eq!(reader.poll().unwrap(), Some(message));
                }
                // It was drained, or its output would pile up in the routine.
                let routine = &mut bifurcation.routine;
                let unread = match left {
                    true => routine::Next::<usize, bifurcation::Right>::next(routine),
                    false => routine::Next::<usize, bifurcation::Left>::next(routine),
                };
                assert_eq!(unread.unwrap(), None);
            }
        })
    }

    #[test]
    fn run_bifurcation() {
        ends(|| {
            let mut bifur = Bifurcation::of(MockBifurcation::new());

            let mut writer = bifur.writer().unwrap();

            let mut left_reader = bifur.at_mut(bifurcation::Left).tee().unwrap();
            let mut right_reader = bifur.at_mut(bifurcation::Right).tee().unwrap();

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
        });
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
        ends(|| {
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
            Add::<dyn Workable<ThreadId = DefaultThread>>::add(
                &mut bifur,
                Box::new(ClosingWorkable),
            )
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
        });
    }
}
