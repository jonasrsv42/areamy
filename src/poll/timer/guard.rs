use super::{Timer, TimerKey};
use core::task::Waker;

/// A timer that is called off when dropped, so a future that ends early has nothing to clean up.
pub struct TimerGuard {
    timer: Timer,
    key: TimerKey,
}

impl TimerGuard {
    pub(super) fn new(timer: Timer, key: TimerKey) -> Self {
        Self { timer, key }
    }

    /// Every poll of the future can come with another waker, for example when it was moved into a
    /// combinator, and only the last one counts.
    pub(crate) fn wake_through(&mut self, waker: &Waker) {
        self.timer.retarget(self.key, waker);
    }

    #[cfg(any(test, debug_assertions))]
    pub(crate) fn timer(&self) -> &Timer {
        &self.timer
    }

    #[cfg(test)]
    pub(crate) fn key(&self) -> TimerKey {
        self.key
    }
}

impl Drop for TimerGuard {
    fn drop(&mut self) {
        self.timer.cancel(self.key);
    }
}
