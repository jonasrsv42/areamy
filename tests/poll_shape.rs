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
struct Duo<A, B = A>(A, B);

struct First;
struct Second;
impl Multiplicity for First {}
impl Multiplicity for Second {}

impl<A: Receivers, B: Receivers> Receivers for Duo<A, B> {
    type Wakers = Duo<A::Wakers, B::Wakers>;
    type Senders = Duo<A::Senders, B::Senders>;

    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
        Duo(
            A::channel(wakers.0, home.clone(), bound),
            B::channel(wakers.1, home, bound),
        )
    }

    fn receivers(senders: &Self::Senders) -> Self {
        Duo(A::receivers(&senders.0), B::receivers(&senders.1))
    }

    fn flush(senders: &Self::Senders) -> Result<(), Error> {
        A::flush(&senders.0)?;
        B::flush(&senders.1)
    }

    fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
        A::renew(&mut senders.0)?;
        B::renew(&mut senders.1)
    }
}

impl<A: Senders, B: Senders> Senders for Duo<A, B> {
    type Wakers = Duo<A::Wakers, B::Wakers>;
    type Receivers = Duo<A::Receivers, B::Receivers>;

    fn channel(
        wakers: Self::Wakers,
        home: Context,
        bound: Option<NonZeroUsize>,
    ) -> Self::Receivers {
        Duo(
            A::channel(wakers.0, home.clone(), bound),
            B::channel(wakers.1, home, bound),
        )
    }

    fn senders(receivers: &Self::Receivers) -> Self {
        Duo(A::senders(&receivers.0), B::senders(&receivers.1))
    }
}

impl<A, B> TrySend<A, First> for Duo<input::Sender<A>, B> {
    fn try_send(&mut self, message: A) -> Result<Accept<A>, Error> {
        self.0.try_send(message)
    }
}

impl<A, B> TrySend<B, Second> for Duo<A, input::Sender<B>> {
    fn try_send(&mut self, message: B) -> Result<Accept<B>, Error> {
        self.1.try_send(message)
    }
}

impl<A, B> Next<A, First> for Duo<output::Receiver<A>, B> {
    fn next(&mut self) -> Result<Option<A>, Error> {
        self.0.next()
    }
}

impl<A, B> Next<B, Second> for Duo<A, output::Receiver<B>> {
    fn next(&mut self) -> Result<Option<B>, Error> {
        self.1.next()
    }
}

/// The node's routine trait: `A` and `B` in, and the same out.
trait DuoRoutine<A, B>:
    TrySend<A, First> + TrySend<B, Second> + Next<A, First> + Next<B, Second> + Flush + Poll
{
}

impl<A, B, F, Fut> DuoRoutine<A, B>
    for FutureRoutine<Duo<Receiver<A>, Receiver<B>>, Duo<Sender<A>, Sender<B>>, F, Fut>
where
    Self: TrySend<A, First> + TrySend<B, Second> + Flush + Poll,
{
}

type DuoWakers = Wakers<Duo<LocalWaker>, Duo<LocalWaker>>;

/// The node: one phase, that runs the routine through one segment.
struct Segment<R>(R);

impl<'params, F> GraphBuilder<'params, DefaultThread> for Segment<F>
where
    F: RoutineFactory<'params, DuoWakers, Routine: DuoRoutine<u8, char>>,
{
    fn build(self: Box<Self>, graph: &mut Graph<'params, DefaultThread>) -> Result<(), Error> {
        let slot = graph.slot();
        let work = slot.cx().clone();
        let waker = || work.wake.local.clone();
        let routine = self.0.create(Wakers {
            input: Duo(waker(), waker()),
            output: Duo(waker(), waker()),
            work: work.clone(),
        });
        graph.add(slot, Segment(routine));
        Ok(())
    }
}

impl<R> Threaded for Segment<R> {
    type ThreadId = DefaultThread;
}

impl<R: DuoRoutine<u8, char>> Pollable for Segment<R> {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        let routine = &mut self.0;
        assert_eq!(routine.try_send(1)?, Accept::Accepted);
        assert_eq!(routine.try_send('a')?, Accept::Accepted);
        routine.flush()?;
        assert!(routine.poll(cx)?.is_ready());
        assert_eq!(Next::<u8, _>::next(routine)?, Some(1));
        assert_eq!(Next::<char, _>::next(routine)?, Some('a'));
        Ok(core::task::Poll::Ready(()))
    }
}

fn segment<'params, Marker>(
    routine: impl IntoRoutineFactory<
        'params,
        DuoWakers,
        Marker,
        Factory: RoutineFactory<'params, DuoWakers, Routine: DuoRoutine<u8, char>>,
    >,
) -> impl GraphBuilder<'params, DefaultThread> {
    Segment(routine.into_factory())
}

async fn relay(
    Duo(bytes, chars): Duo<Receiver<u8>, Receiver<char>>,
    Duo(bytes_out, chars_out): Duo<Sender<u8>, Sender<char>>,
) -> Result<(), Error> {
    while let Input::Data(byte) = bytes.recv().await? {
        bytes_out.send(byte).await?;
    }
    while let Input::Data(char) = chars.recv().await? {
        chars_out.send(char).await?;
    }
    Ok(())
}

#[test]
fn an_async_fn_runs_with_two_inputs_and_two_outputs() -> Result<(), Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    thread.add(segment(relay));
    thread.run()
}
