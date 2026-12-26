//! The timers of the poll thread that runs here, so that a [sleep](fn@crate::poll::sleep) can find
//! them. If a node runs another poll thread inside its poll, that one sets its own timers and puts
//! the outer ones back when it is done.
//!
//! This is a stopgap until std lets us put the timers in the `Context` of the future
//! (`context_ext`). But beware that a combinator which makes its own `Context` from a waker would
//! drop it, and this survives that.

use crate::poll::timer::Timers;

use core::cell::Cell;

thread_local! {
    static CURRENT: Cell<Option<Timers>> = const { Cell::new(None) };
}

/// Sets the current timers. Dropping it puts the previous ones back, also on a panic.
pub(crate) struct ThreadLocalGuard {
    prev: Option<Timers>,
}

impl ThreadLocalGuard {
    pub(crate) fn set(timers: Timers) -> Self {
        Self {
            prev: CURRENT.replace(Some(timers)),
        }
    }
}

impl Drop for ThreadLocalGuard {
    fn drop(&mut self) {
        CURRENT.set(self.prev.take());
    }
}

/// The timers of the poll thread that runs here, or `None` if there is none.
pub(crate) fn current() -> Option<Timers> {
    // Take it out and put it back, then there is no borrow that could panic.
    CURRENT.with(|c| {
        let timers = c.take();
        let out = timers.clone();
        c.set(timers);
        out
    })
}
