use crate::graph::marker::Connection;
use crate::wake;

mod default;

/// A [`Schedule`] connection takes a waker to wake at some future point. When is up to the
/// implementation, which states it. Not the wiring
/// verb [crate::Schedules].
///
/// Bound once, not passed per refusal: there is no try-then-register race, and a wake only means
/// "retry". A concrete [wake::Waker]: not generic over the waker (a node behind a dyn sink
/// can't pick one), not a poll `Context` (no timers in `graph`).
pub trait Schedule: Connection {
    /// Schedule `waker`. By value: the connection keeps it, so the caller decides whether to
    /// clone.
    fn schedule(&mut self, waker: wake::Waker);
}
