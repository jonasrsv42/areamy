use crate::poll::Context;
use crate::poll::future::output;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;

/// What an async fn sends its node's output through: a [Sender](output::Sender), or a bundle of
/// them where the node has several outputs.
///
/// To implement it for a bundle, see [a node of a new shape](super::Receivers#new-shapes).
pub trait Senders: Sized {
    /// The wakers the node hands over in [Wakers::output](crate::poll::Wakers::output), one per
    /// sender.
    type Wakers;
    /// The node's end, one receiver per sender.
    type Receivers;
    /// One queue per sender, each as [output::channel] makes it.
    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>)
    -> Self::Receivers;
    /// Senders into the queues, which every segment shares.
    fn senders(receivers: &Self::Receivers) -> Self;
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
