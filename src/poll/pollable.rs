use crate::error::Error;
use crate::poll::Context;
use crate::thread::Threaded;

/// [`Pollable`] is an event-driven node.
///
/// Unlike [crate::work::Workable], which blocks until work is done, [Pollable::poll] does what it
/// can and returns. It isn't polled again until it is woken, so when there may be more to do the
/// node wakes itself through its [Context].
///
/// As with [crate::work::Workable] the [ThreadId](Threaded::ThreadId) keeps a node on the thread it
/// belongs to. Adding it to another one doesn't compile.
///
/// Returning `Ready` or `Closed` means that the node is done, and it is dropped.
pub trait Pollable: Threaded {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error>;
}
