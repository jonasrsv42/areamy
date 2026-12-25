use crate::poll::Context;
use crate::poll::future::output;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;

/// What an `async fn` writes its output to. That is one [Sender](output::Sender), or a struct of
/// them when the node has several outputs.
pub trait Senders: Sized {
    /// The wakers the node hands over in [Wakers::output](crate::poll::Wakers::output), one per
    /// sender.
    type Wakers;
    /// The receiving side, kept by the node.
    type Receivers;
    /// Create the queues. The node keeps the receivers, and [Self::senders] makes the other side.
    /// `home` is the context the routine is polled with.
    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>)
    -> Self::Receivers;
    /// Senders for the next future. They feed the same queues as before.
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
