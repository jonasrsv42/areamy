//! The timer of the node being polled right now, so that a [sleep](fn@crate::poll::sleep) can find
//! it.
//!
//! One is enough, since a thread polls one node at a time. If that poll runs another poll thread
//! inside of it, the inner nodes set their own timer and the outer one is put back after each.
//!
//! This is a stopgap until std lets us put the timer in the `Context` of the future
//! (`context_ext`). But beware that a combinator which makes its own `Context` from a waker would
//! drop it, and this survives that.

use crate::poll::timer::Timer;

use core::cell::Cell;

thread_local! {
    static CURRENT: Cell<Option<Timer>> = const { Cell::new(None) };
}

/// Sets the current timer for one poll. Dropping it puts the previous one back, also on a panic.
pub(crate) struct ThreadLocalGuard {
    prev: Option<Timer>,
}

impl ThreadLocalGuard {
    pub(crate) fn set(timer: Timer) -> Self {
        Self {
            prev: CURRENT.replace(Some(timer)),
        }
    }
}

impl Drop for ThreadLocalGuard {
    fn drop(&mut self) {
        CURRENT.set(self.prev.take());
    }
}

/// Timer of the node currently being polled on this thread, if any.
pub(crate) fn current() -> Option<Timer> {
    // Cell take/set-back: no borrow flag, no panic path.
    CURRENT.with(|c| {
        let timer = c.take();
        let out = timer.clone();
        c.set(timer);
        out
    })
}

/// Is `timer` that of the node being polled right now? `None` outside of a poll.
#[cfg(debug_assertions)]
pub(crate) fn current_same_target(timer: &Timer) -> Option<bool> {
    CURRENT.with(|c| {
        let current = c.take();
        let same = current.as_ref().map(|cur| cur.same_target(timer));
        c.set(current);
        same
    })
}
