//! A node shape of one's own runs an async fn: two inputs and two outputs, by the steps of
//! `poll::future::Receivers`' "New shapes".

use areamy::graph::Multiplicity;
use areamy::poll::future::{FutureRoutine, Input, Receiver, Receivers, Sender, Senders};
use areamy::poll::future::{input, output};
use areamy::poll::{Context, Graph, GraphBuilder, IntoRoutineFactory, RoutineFactory, Wakers};
use areamy::wake::LocalWaker;
use areamy::{Accept, DefaultThread, Error, Flush, Next, Poll, Pollable, Threaded, TrySend, poll};
use std::num::NonZeroUsize;

/// One per input, or per output.
struct Duo<T>([T; 2]);

/// The input, or the output, at `INDEX` of a [Duo].
struct Nth<const INDEX: usize>;
impl Multiplicity for Nth<0> {}
impl Multiplicity for Nth<1> {}

impl<T: Receivers> Receivers for Duo<T> {
    type Wakers = Duo<T::Wakers>;
    type Senders = Duo<T::Senders>;

    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
        Duo(wakers.0.map(|waker| T::channel(waker, home.clone(), bound)))
    }

    fn receivers(senders: &Self::Senders) -> Self {
        Duo(senders.0.each_ref().map(T::receivers))
    }

    fn flush(senders: &Self::Senders) -> Result<(), Error> {
        senders.0.iter().try_for_each(T::flush)
    }

    fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
        senders.0.iter_mut().try_for_each(T::renew)
    }
}

impl<T: Senders> Senders for Duo<T> {
    type Wakers = Duo<T::Wakers>;
    type Receivers = Duo<T::Receivers>;

    fn channel(
        wakers: Self::Wakers,
        home: Context,
        bound: Option<NonZeroUsize>,
    ) -> Self::Receivers {
        Duo(wakers.0.map(|waker| T::channel(waker, home.clone(), bound)))
    }

    fn senders(receivers: &Self::Receivers) -> Self {
        Duo(receivers.0.each_ref().map(T::senders))
    }
}

impl<T, const INDEX: usize> TrySend<T, Nth<INDEX>> for Duo<input::Sender<T>>
where
    Nth<INDEX>: Multiplicity,
{
    fn try_send(&mut self, message: T) -> Result<Accept<T>, Error> {
        self.0[INDEX].try_send(message)
    }
}

impl<T, const INDEX: usize> Next<T, Nth<INDEX>> for Duo<output::Receiver<T>>
where
    Nth<INDEX>: Multiplicity,
{
    fn next(&mut self) -> Result<Option<T>, Error> {
        self.0[INDEX].next()
    }
}

/// The node's routine trait.
trait DuoRoutine<T>:
    TrySend<T, Nth<0>> + TrySend<T, Nth<1>> + Next<T, Nth<0>> + Next<T, Nth<1>> + Flush + Poll
{
}

impl<T, F, Fut> DuoRoutine<T> for FutureRoutine<Duo<Receiver<T>>, Duo<Sender<T>>, F, Fut> where
    Self: Poll
{
}

/// The node: a routine's factory, then the routine, which one poll runs through a segment.
struct Segment<R>(R);

impl<R> Threaded for Segment<R> {
    type ThreadId = DefaultThread;
}

impl<'params, F> GraphBuilder<'params, DefaultThread> for Segment<F>
where
    F: RoutineFactory<'params, Wakers<Duo<LocalWaker>, Duo<LocalWaker>>, Routine: DuoRoutine<u8>>,
{
    fn build(self: Box<Self>, graph: &mut Graph<'params, DefaultThread>) -> Result<(), Error> {
        let slot = graph.slot();
        let work = slot.cx().clone();
        let wakers = || Duo([work.wake.local.clone(), work.wake.local.clone()]);
        let routine = self.0.create(Wakers {
            input: wakers(),
            output: wakers(),
            work: work.clone(),
        });
        graph.add(slot, Segment(routine));
        Ok(())
    }
}

impl<R: DuoRoutine<u8>> Pollable for Segment<R> {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        let Self(routine) = self;
        let first = TrySend::<_, Nth<0>>::try_send(routine, 1)?;
        let second = TrySend::<_, Nth<1>>::try_send(routine, 2)?;
        assert_eq!([first, second], [Accept::Accepted, Accept::Accepted]);
        routine.flush()?;
        assert!(routine.poll(cx)?.is_ready());
        assert_eq!(Next::<_, Nth<0>>::next(routine)?, Some(1));
        assert_eq!(Next::<_, Nth<1>>::next(routine)?, Some(2));
        Ok(core::task::Poll::Ready(()))
    }
}

async fn relay(Duo(inputs): Duo<Receiver<u8>>, Duo(outputs): Duo<Sender<u8>>) -> Result<(), Error> {
    for (input, output) in inputs.iter().zip(&outputs) {
        while let Input::Data(value) = input.recv().await? {
            output.send(value).await?;
        }
    }
    Ok(())
}

#[test]
fn an_async_fn_runs_with_two_inputs_and_two_outputs() -> Result<(), Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    thread.add(Segment(relay.into_factory()));
    thread.run()
}
