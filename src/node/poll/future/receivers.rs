use crate::error::Error;
use crate::poll::Context;
use crate::poll::future::input;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;

/// What an `async fn` reads its input from. That is one [Receiver](input::Receiver), or a struct of
/// them when the node has several inputs, like `Inputs<Receiver<L>, Receiver<R>>`.
///
/// # New shapes
///
/// Building a node with other inputs? Implement this for your own struct by forwarding to each
/// field, and [Senders](super::Senders) in the same way if it has several outputs.
///
/// The node keeps the other side of the queues. Give that [TrySend](crate::TrySend) for each input
/// and [Next](crate::Next) for each output, then [FutureRoutine](super::FutureRoutine) has them too
/// and can implement the routine trait of your node.
pub trait Receivers: Sized {
    /// The wakers the node hands over in [Wakers::input](crate::poll::Wakers::input), one per
    /// receiver.
    type Wakers;
    /// The sending side, kept by the node.
    type Senders;
    /// Create the queues. The node keeps the senders, and [Self::receivers] makes the other side.
    /// `home` is the context the routine is polled with.
    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders;
    /// Receivers for the next future.
    fn receivers(senders: &Self::Senders) -> Self;
    /// Sends every receiver its [Input::Flush](input::Input::Flush).
    fn flush(senders: &Self::Senders) -> Result<(), Error>;
    /// Get the queues ready for the next future. An error if the last one returned before it had
    /// read everything, the Flush included.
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
