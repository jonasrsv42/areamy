//! What we call when a thread exits. The callbacks live in a guard, so that an exit nobody planned
//! for (a panic, or a spawn the OS refused) calls them too, when the guard drops.

use super::NeverStarted;
use super::done::Done;
use super::isolate::isolate;

pub type OnDone<'params> = Box<dyn FnOnce(&Done) + Send + 'params>;

/// Holds the callbacks until the thread's task starts, then a [RunGuard] takes over. If this drops
/// before that the OS refused to spawn the thread and the task never ran, so the callbacks get a
/// [NeverStarted] as [Done::Error].
///
/// The OS's reason isn't known here, since we are dropped inside the refused spawn. `join` has it.
pub struct InitGuard<'params> {
    callbacks: Vec<OnDone<'params>>,
    /// The name we put in a [NeverStarted].
    thread: &'static str,
}

impl<'params> InitGuard<'params> {
    pub fn new(thread: &'static str, callbacks: Vec<OnDone<'params>>) -> Self {
        Self { callbacks, thread }
    }

    /// Moves the callbacks to a [RunGuard], which leaves nothing for our drop to call.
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
/// with the real [Done]. If any are left when this drops we are unwinding, so they get
/// [Done::Panic].
pub struct RunGuard<'params> {
    callbacks: Vec<OnDone<'params>>,
}

impl<'params> RunGuard<'params> {
    /// Takes the callbacks for a normal exit, which leaves nothing for our drop to call.
    pub fn drain(mut self) -> Vec<OnDone<'params>> {
        core::mem::take(&mut self.callbacks)
    }
}

impl Drop for RunGuard<'_> {
    fn drop(&mut self) {
        if self.callbacks.is_empty() {
            return;
        }
        // Undrained means unwinding. A future early return between `start` and `drain` would
        // report a clean exit as a panic; this trips on it in debug builds instead.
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

/// A panic in the callback stops here. We may already be unwinding, and then a second panic that got
/// out would abort the process.
fn invoke(cb: OnDone<'_>, done: &Done) {
    if isolate(move || cb(done)) {
        #[cfg(not(feature = "silent"))]
        isolate(|| eprintln!("on_done callback panicked, ignoring"));
    }
}
