//! How messages get from the async fn out to the node. A full queue makes the future wait. The node
//! is woken only if it had run out of items, so a burst of sends costs one wake.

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

/// A new queue. `output` is woken when there is something to take and `home` is the context the
/// future is polled with.
pub fn channel<T>(
    output: LocalWaker,
    home: Context,
    bound: Option<NonZeroUsize>,
) -> (Sender<T>, Receiver<T>) {
    let shared = Rc::new(Shared::new(output, home.wake, home.timers, bound));
    (
        Sender {
            shared: shared.clone(),
        },
        Receiver { shared },
    )
}
