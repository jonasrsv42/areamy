//! What we call when a thread exits. The callbacks live in a guard, so that an exit nobody planned
//! for (a panic, or a spawn the OS refused) calls them too, when the guard drops.

use super::NeverStarted;
use super::done::Done;
use super::isolate::isolate;

pub type OnDone<'params> = Box<dyn FnOnce(&Done) + Send + 'params>;

/// Holds the callbacks until the thread starts. If it is dropped before that the OS refused us the
/// thread, and then they are called with [NeverStarted].
///
/// That drop happens inside the refused spawn, before we know the OS's reason. Only `join` has it.
pub struct InitGuard<'params> {
    callbacks: Vec<OnDone<'params>>,
    thread: &'static str,
}

impl<'params> InitGuard<'params> {
    pub fn new(thread: &'static str, callbacks: Vec<OnDone<'params>>) -> Self {
        Self { callbacks, thread }
    }

    /// Moves the callbacks to a [RunGuard], so that dropping this guard calls nothing.
    pub fn start(mut self) -> RunGuard<'params> {
        RunGuard {
            callbacks: core::mem::take(&mut self.callbacks),
        }
    }
}

impl Drop for InitGuard<'_> {
    fn drop(&mut self) {
        if self.callbacks.is_empty() {
            return;
        }
        let never_started = NeverStarted {
            thread: self.thread,
            reason: None,
        }
        .into_error();
        fire(
            core::mem::take(&mut self.callbacks),
            &Done::Error(&never_started),
        );
    }
}

/// Holds the callbacks while the task runs. A normal exit [drain](Self::drain)s them and calls them
/// with the real [Done]. If any are left when this drops the thread is unwinding, so they get
/// [Done::Panic].
pub struct RunGuard<'params> {
    callbacks: Vec<OnDone<'params>>,
}

impl<'params> RunGuard<'params> {
    /// Takes the callbacks for a normal exit, so that dropping this guard calls nothing.
    pub fn drain(mut self) -> Vec<OnDone<'params>> {
        core::mem::take(&mut self.callbacks)
    }
}

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        if self.callbacks.is_empty() {
            return;
        }
        // Callbacks are only left here if the thread is unwinding. An early return between `start`
        // and `drain` would report a clean exit as a panic, so debug builds stop on it instead.
        debug_assert!(
            std::thread::panicking(),
            "RunGuard dropped undrained outside a panic: drain it on every exit"
        );
        fire(core::mem::take(&mut self.callbacks), &Done::Panic);
    }
}

/// Calls every callback in order. One that panics doesn't stop the next.
pub fn fire(callbacks: Vec<OnDone<'_>>, done: &Done) {
    for cb in callbacks {
        invoke(cb, done);
    }
}

/// A panic in the callback stops here. The thread may already be unwinding, and then a second panic
/// that got out would abort the process.
fn invoke(cb: OnDone<'_>, done: &Done) {
    if isolate(move || cb(done)) {
        #[cfg(not(feature = "silent"))]
        isolate(|| eprintln!("on_done callback panicked, ignoring"));
    }
}
