use crate::error::Error;
use crate::poll::Context;
use crate::poll::future::input;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;

/// What an async fn receives its node's input through: a [Receiver](input::Receiver), or a bundle
/// of them where the node has several inputs, e.g. a biunion's `Inputs<Receiver<L>, Receiver<R>>`.
///
/// # New shapes
///
/// For a node of a new shape to run async fns:
///
/// - Where it has several inputs, their bundle implements [Receivers] field by field; where it has
///   several outputs, theirs implements [Senders](super::Senders).
/// - The bundle's other ends, which the node holds, take each input ([TrySend](crate::TrySend)) and
///   give each output ([Next](crate::Next)) at its [Multiplicity](crate::graph::Multiplicity).
/// - [FutureRoutine](super::FutureRoutine) implements the node's routine trait, e.g.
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
    /// The wakers the node hands over in [Wakers::input](crate::poll::Wakers::input), one per
    /// receiver.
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
