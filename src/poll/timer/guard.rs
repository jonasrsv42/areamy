use super::{Timer, TimerKey};

/// A timer that is called off when dropped, so a future that ends early has nothing to clean up.
pub struct TimerGuard {
    timer: Timer,
    key: TimerKey,
}

impl TimerGuard {
    pub(super) fn new(timer: Timer, key: TimerKey) -> Self {
        Self { timer, key }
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
