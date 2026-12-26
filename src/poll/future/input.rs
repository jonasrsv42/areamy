//! How messages get from the node into the async fn. If the queue is full the node is refused, and
//! woken to try again once the future has taken an item.
//!
//! We don't use a [poll::edge](crate::poll::edge) here since that closes for good, but this starts
//! afresh after every flush.

mod receiver;
mod sender;
mod shared;
#[cfg(test)]
mod tests;

pub use receiver::Receiver;
pub use sender::Sender;

use crate::poll::Context;
use crate::wake::LocalWaker;
use alloc::rc::Rc;
use core::num::NonZeroUsize;
use shared::Shared;

/// What the future reads. After a `Flush` nothing more comes, so send what you still hold and
/// return.
pub enum Input<T> {
    Data(T),
    Flush,
}

/// A new queue. `input` is woken when a full queue gets room and `home` is the context the future
/// is polled with.
pub fn channel<T>(
    input: LocalWaker,
    home: Context,
    bound: Option<NonZeroUsize>,
) -> (Sender<T>, Receiver<T>) {
    let shared = Rc::new(Shared::new(input, home.wake, home.timers, bound));
    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}
