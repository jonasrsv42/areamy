//! An async fn as a poll node's routine, whatever the node's inputs and outputs: [FutureRoutine].

use crate::any_err;
use crate::error::{AnyErr, Error};
use crate::graph::Multiplicity;
use crate::node::poll::factory::{IntoRoutineFactory, RoutineFactory, Wakers};
use crate::node::routine;
use crate::poll::Context;
use crate::poll::future::{input, output};
use crate::wake::LocalWaker;
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::Pin;

pub mod once;

/// What an async fn receives its node's input through: a [Receiver](input::Receiver), or a bundle
/// of them where the node has several inputs, e.g. a biunion's `Inputs<Receiver<L>, Receiver<R>>`.
///
/// # New shapes
///
/// For a node of a new shape to run async fns:
///
/// - Where it has several inputs, their bundle implements [Receivers] field by field; where it has
///   several outputs, theirs implements [Senders].
/// - The bundle's other ends, which the node holds, take each input ([TrySend](crate::TrySend)) and
///   give each output ([Next](crate::Next)) at its [Multiplicity](crate::graph::Multiplicity).
/// - [FutureRoutine] implements the node's routine trait, e.g.
///   `impl LineRoutine<..> for FutureRoutine<..> where Self: TrySend<..> + Flush + Poll`.
///
/// ```
/// use areamy::graph::Multiplicity;
/// use areamy::poll::future::{Input, Receiver, Receivers, Sender, Senders, input, output};
/// use areamy::poll::{Context, IntoRoutineFactory, RoutineFactory, Wakers};
/// use areamy::{Accept, Error, Next, TrySend, wake::LocalWaker};
/// use std::num::NonZeroUsize;
///
/// /// One per input, or per output, of a node with two of each.
/// struct Duo<A, B = A>(A, B);
///
/// impl<A: Receivers, B: Receivers> Receivers for Duo<A, B> {
///     type Wakers = Duo<A::Wakers, B::Wakers>;
///     type Senders = Duo<A::Senders, B::Senders>;
///
///     fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
///         Duo(A::channel(wakers.0, home.clone(), bound), B::channel(wakers.1, home, bound))
///     }
///     fn receivers(senders: &Self::Senders) -> Self {
///         Duo(A::receivers(&senders.0), B::receivers(&senders.1))
///     }
///     fn flush(senders: &Self::Senders) -> Result<(), Error> {
///         A::flush(&senders.0)?;
///         B::flush(&senders.1)
///     }
///     fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
///         A::renew(&mut senders.0)?;
///         B::renew(&mut senders.1)
///     }
/// }
///
/// impl<A: Senders, B: Senders> Senders for Duo<A, B> {
///     type Wakers = Duo<A::Wakers, B::Wakers>;
///     type Receivers = Duo<A::Receivers, B::Receivers>;
///
///     fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Receivers {
///         Duo(A::channel(wakers.0, home.clone(), bound), B::channel(wakers.1, home, bound))
///     }
///     fn senders(receivers: &Self::Receivers) -> Self {
///         Duo(A::senders(&receivers.0), B::senders(&receivers.1))
///     }
/// }
///
/// struct First;
/// impl Multiplicity for First {}
/// impl<A, B> TrySend<A, First> for Duo<input::Sender<A>, B> {
///     fn try_send(&mut self, message: A) -> Result<Accept<A>, Error> {
///         self.0.try_send(message)
///     }
/// }
/// impl<A, B> Next<A, First> for Duo<output::Receiver<A>, B> {
///     fn next(&mut self) -> Result<Option<A>, Error> {
///         self.0.next()
///     }
/// }
/// // and so for the second
///
/// async fn relay(
///     input: Duo<Receiver<u8>, Receiver<char>>,
///     output: Duo<Sender<u8>, Sender<char>>,
/// ) -> Result<(), Error> {
///     while let (Input::Data(a), Input::Data(b)) = (input.0.recv().await?, input.1.recv().await?) {
///         output.0.send(a).await?;
///         output.1.send(b).await?;
///     }
///     Ok(())
/// }
///
/// type DuoWakers = Wakers<Duo<LocalWaker>, Duo<LocalWaker>>;
/// fn node<'params, Marker>(
///     routine: impl IntoRoutineFactory<
///         'params,
///         DuoWakers,
///         Marker,
///         Factory: RoutineFactory<'params, DuoWakers, Routine: TrySend<u8, First> + Next<u8, First>>,
///     >,
/// ) {
/// }
/// node(relay);
/// ```
pub trait Receivers: Sized {
    /// The wakers the node hands over in [Wakers::input], one per receiver.
    type Wakers;
    /// The node's end, one sender per receiver.
    type Senders;
    /// One queue per receiver, each as [input::channel] makes it.
    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders;
    /// Receivers of the current segment's queues.
    fn receivers(senders: &Self::Senders) -> Self;
    /// Sends every receiver its [Input::Flush](input::Input::Flush).
    fn flush(senders: &Self::Senders) -> Result<(), Error>;
    /// Ends the segment of every queue, as [input::Sender::renew].
    fn renew(senders: &mut Self::Senders) -> Result<(), Error>;
}

/// What an async fn sends its node's output through: a [Sender](output::Sender), or a bundle of
/// them where the node has several outputs.
///
/// To implement it for a bundle, see [a node of a new shape](Receivers#new-shapes).
pub trait Senders: Sized {
    /// The wakers the node hands over in [Wakers::output], one per sender.
    type Wakers;
    /// The node's end, one receiver per sender.
    type Receivers;
    /// One queue per sender, each as [output::channel] makes it.
    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>)
    -> Self::Receivers;
    /// Senders into the queues, which every segment shares.
    fn senders(receivers: &Self::Receivers) -> Self;
}

impl<T> Receivers for input::Receiver<T> {
    type Wakers = LocalWaker;
    type Senders = input::Sender<T>;

    fn channel(wakers: LocalWaker, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
        input::channel(wakers, home, bound).0
    }

    fn receivers(senders: &Self::Senders) -> Self {
        senders.receiver()
    }

    fn flush(senders: &Self::Senders) -> Result<(), Error> {
        senders.flush()
    }

    fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
        senders.renew().map(drop)
    }
}

impl<T> Senders for output::Sender<T> {
    type Wakers = LocalWaker;
    type Receivers = output::Receiver<T>;

    fn channel(wakers: LocalWaker, home: Context, bound: Option<NonZeroUsize>) -> Self::Receivers {
        output::channel(wakers, home, bound).1
    }

    fn senders(receivers: &Self::Receivers) -> Self {
        receivers.sender()
    }
}

/// The futures of a [FutureRoutine], like an iterator handed each segment's ends: one per segment
/// from an [FnMut], a single one from [once::factory].
pub trait Futures<InputType, OutputType, Fut> {
    /// The next segment's future; `None` once there are no more.
    fn next(&mut self, input: InputType, output: OutputType) -> Option<Fut>;
    /// Whether every future was made.
    fn spent(&self) -> bool;
}

impl<InputType, OutputType, F, Fut> Futures<InputType, OutputType, Fut> for F
where
    F: FnMut(InputType, OutputType) -> Fut,
{
    fn next(&mut self, input: InputType, output: OutputType) -> Option<Fut> {
        Some(self(input, output))
    }

    fn spent(&self) -> bool {
        false
    }
}

/// The routine of an async fn from a node's [Receivers] to its [Senders].
///
/// The future runs one segment. A Flush of the node gives every receiver an
/// [Input::Flush](input::Input::Flush); the future returns `Ok(())` once it has read them all
/// (anything left unread is a fatal error), the node forwards the Flush, and the next segment has a
/// new future with fresh queues.
///
/// It lives on the node's thread only, so it can hold non-[Send] types.
pub struct FutureRoutine<InputType: Receivers, OutputType: Senders, F, Fut> {
    /// Its receivers go to the future only, so a clean segment end reuses the queues.
    input: InputType::Senders,
    output: OutputType::Receivers,
    factory: F,
    /// Boxed per segment: polled through `&mut self`, so it can't be pinned in place.
    future: Option<Pin<Box<Fut>>>,
}

impl<InputType, OutputType, F, Fut> FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
{
    fn refuse_if_spent(&self) -> Result<(), Error> {
        match self.future.is_none() && self.factory.spent() {
            true => Err(any_err!(Box::new(once::Exhausted) as Box<dyn AnyErr>)),
            false => Ok(()),
        }
    }
}

impl<InputType, OutputType, F, Fut> FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: FnMut(InputType, OutputType) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    /// Create a [RoutineFactory] from an `async fn` or a closure returning a future, unbounded
    /// until [Factory::bounded]. The future may borrow from the enclosing scope (`'params`).
    /// Without options, a node takes the async fn itself: `thread.line(triple)`. Examples:
    /// [poll::future](crate::poll::future).
    pub fn factory(factory: F) -> Factory<InputType, OutputType, F, Fut> {
        Factory::new(factory)
    }
}

/// [RoutineFactory] of a [FutureRoutine], with its options. Made by [FutureRoutine::factory] or
/// [once::factory].
pub struct Factory<InputType, OutputType, F, Fut> {
    factory: F,
    bound: Option<NonZeroUsize>,
    /// `fn` keeps the factory `Send` whatever the future.
    routine: PhantomData<fn() -> (InputType, OutputType, Fut)>,
}

impl<InputType, OutputType, F, Fut> Factory<InputType, OutputType, F, Fut> {
    fn new(factory: F) -> Self {
        Self {
            factory,
            bound: None,
            routine: PhantomData,
        }
    }

    /// Caps every input and output queue at `bound`, each on its own; `None` is unbounded. The
    /// routine's queues, not the node's input edges (those are the node builder's `.bounded`). Close
    /// drops what the queues hold; Flush before closing to deliver it.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }
}

impl<'params, InputType, OutputType, F, Fut>
    RoutineFactory<'params, Wakers<InputType::Wakers, OutputType::Wakers>>
    for Factory<InputType, OutputType, F, Fut>
where
    InputType: Receivers + 'params,
    OutputType: Senders + 'params,
    F: Futures<InputType, OutputType, Fut> + Send + 'params,
    Fut: Future<Output = Result<(), Error>> + 'params,
{
    type Routine = FutureRoutine<InputType, OutputType, F, Fut>;

    fn create(self, wakers: Wakers<InputType::Wakers, OutputType::Wakers>) -> Self::Routine {
        // `work` is the context the routine is polled with: the queues' home, whose timer
        // re-polls the routine at a `*_with_timeout` deadline.
        FutureRoutine {
            input: InputType::channel(wakers.input, wakers.work.clone(), self.bound),
            output: OutputType::channel(wakers.output, wakers.work, self.bound),
            factory: self.factory,
            future: None,
        }
    }
}

impl<'params, InputType, OutputType, F, Fut>
    IntoRoutineFactory<
        'params,
        Wakers<InputType::Wakers, OutputType::Wakers>,
        (InputType, OutputType),
    > for F
where
    InputType: Receivers + 'params,
    OutputType: Senders + 'params,
    F: FnMut(InputType, OutputType) -> Fut + Send + 'params,
    Fut: Future<Output = Result<(), Error>> + 'params,
{
    type Factory = Factory<InputType, OutputType, F, Fut>;

    fn into_factory(self) -> Self::Factory {
        FutureRoutine::factory(self)
    }
}

impl<InputType, OutputType, F, Fut, InType, MultiplicityType>
    routine::TrySend<InType, MultiplicityType> for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers<Senders: routine::TrySend<InType, MultiplicityType>>,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
    MultiplicityType: Multiplicity,
{
    fn try_send(&mut self, message: InType) -> Result<routine::Accept<InType>, Error> {
        // Checked here, not at the next poll: the queue would take it and nobody reads it.
        self.refuse_if_spent()?;
        self.input.try_send(message)
    }
}

impl<InputType, OutputType, F, Fut, OutType, MultiplicityType>
    routine::Next<OutType, MultiplicityType> for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders<Receivers: routine::Next<OutType, MultiplicityType>>,
    MultiplicityType: Multiplicity,
{
    fn next(&mut self) -> Result<Option<OutType>, Error> {
        self.output.next()
    }
}

impl<InputType, OutputType, F, Fut> routine::Flush for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
{
    fn flush(&mut self) -> Result<(), Error> {
        // Must error: the node would enter Flushing with no future to finish it, and hang.
        self.refuse_if_spent()?;
        InputType::flush(&self.input)
    }
}

impl<InputType, OutputType, F, Fut> routine::Poll for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
    Fut: Future<Output = Result<(), Error>>,
{
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        if self.future.is_none() {
            let input = InputType::receivers(&self.input);
            let output = OutputType::senders(&self.output);
            self.future = self.factory.next(input, output).map(Box::pin);
        }
        // Spent: nothing to drive. Never Flushing here, as `flush` refuses first.
        let Some(future) = self.future.as_mut() else {
            return Ok(core::task::Poll::Pending);
        };

        let mut std_cx = core::task::Context::from_waker(&cx.wake.sync);
        match future.as_mut().poll(&mut std_cx) {
            core::task::Poll::Ready(result) => {
                self.future = None;
                result?;
                // Before Input next sends: it resumes as soon as the node is back to Running.
                InputType::renew(&mut self.input)?;
                Ok(core::task::Poll::Ready(()))
            }
            core::task::Poll::Pending => Ok(core::task::Poll::Pending),
        }
    }
}
