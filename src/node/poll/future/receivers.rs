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
/// A whole one, with two inputs and two outputs: `tests/poll_shape.rs`.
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
