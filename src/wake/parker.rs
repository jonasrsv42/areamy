use alloc::sync::Arc;
use alloc::task::Wake;
use core::cell::Cell;
use core::marker::PhantomData;
use core::mem;
use core::task::Waker;
use std::sync::{Condvar, Mutex};
use std::time::Instant;

/// [`Parker`] puts a thread to sleep until someone wakes it. A wake that comes too early is not
/// lost, since it makes the next park return at once. Several wakes before a park count as one.
///
/// Unlike with `thread::park` we can hand out the waker before we know which thread will sleep.
pub(crate) struct Parker {
    /// Shared with every waker. Only one parker may sleep on it, since a wake only notifies one.
    inner: Arc<Inner>,
    /// Makes it `!Sync` but still `Send`, so that only one thread at a time can park.
    _single: PhantomData<Cell<()>>,
}

struct Inner {
    state: Mutex<State>,
    unpark: Condvar,
}

#[derive(Default)]
struct State {
    /// Set by a wake, and cleared by the park that it ends.
    woken: bool,
    /// Someone sleeps on `unpark`, so a wake has to notify.
    parked: bool,
}

impl Parker {
    pub(crate) fn new() -> Self {
        Self {
            inner: Arc::new(Inner {
                state: Mutex::new(State::default()),
                unpark: Condvar::new(),
            }),
            _single: PhantomData,
        }
    }

    /// A waker that ends the sleep.
    pub(crate) fn waker(&self) -> Waker {
        Waker::from(self.inner.clone())
    }

    /// Sleep until woken. If a wake has come since the last park we return at once.
    pub(crate) fn park(&self) {
        self.sleep(None);
    }

    /// Same as [Self::park], but we give up at `deadline`. A wake that is there by then is used up,
    /// so that it doesn't end the next park too.
    pub(crate) fn park_until(&self, deadline: Instant) {
        self.sleep(Some(deadline));
    }

    /// Without a deadline we sleep for as long as it takes.
    fn sleep(&self, deadline: Option<Instant>) {
        // We can ignore poison, since the state is two bools and any combination of them is valid.
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        // Woken before we parked, so we don't sleep. `parked` stays clear, so wakes skip the
        // notify.
        if state.woken {
            state.woken = false;
            return;
        }
        // Tell wakes to notify. It is cleared by our timeout, or by a wake, which also sets `woken`
        // and so ends the loop.
        state.parked = true;
        // A loop, since the condvar may return without a wake.
        while !state.woken {
            state = match deadline {
                None => self
                    .inner
                    .unpark
                    .wait(state)
                    .unwrap_or_else(|p| p.into_inner()),
                Some(deadline) => {
                    // Computed again each turn, so that a spurious return doesn't restart the wait.
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    // We timed out without a wake. `woken` is checked first, so a wake wins a tie.
                    // Wakes don't have to notify us anymore since we are leaving.
                    if remaining.is_zero() {
                        state.parked = false;
                        return;
                    }
                    self.inner
                        .unpark
                        .wait_timeout(state, remaining)
                        // We ignore the timed out flag, the loop checks `woken` and the clock.
                        .map(|(state, _)| state)
                        .unwrap_or_else(|p| p.into_inner().0)
                }
            };
        }
        state.woken = false;
    }
}

#[cfg(test)]
impl Parker {
    /// Takes the pending wake, so that the next check only sees wakes from after this one.
    pub(crate) fn take_woken(&self) -> bool {
        let mut state = self.inner.state.lock().unwrap_or_else(|p| p.into_inner());
        mem::take(&mut state.woken)
    }

    /// Lets another thread see if the parker sleeps.
    pub(crate) fn parked_probe(&self) -> impl Fn() -> bool + Send + 'static + use<> {
        let inner = self.inner.clone();
        move || inner.state.lock().unwrap_or_else(|p| p.into_inner()).parked
    }
}

impl Wake for Inner {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        let parked = {
            // We ignore poison, same as in `sleep`.
            let mut state = self.state.lock().unwrap_or_else(|p| p.into_inner());
            // If nobody sleeps this stays for the next park. Several wakes become one.
            state.woken = true;
            // Take `parked`, so that this wake notifies and a later one sees false and skips it.
            mem::take(&mut state.parked)
        };
        // Notify after unlocking, so that the woken thread doesn't block straight on our lock. When
        // nobody sleeps we skip it, which saves a syscall.
        if parked {
            self.unpark.notify_one();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::sync::tests::wait_until;
    use crate::tests::support::{DEADLINE, deadline};
    use core::time::Duration;
    use std::thread;

    #[test]
    fn wake_by_ref_wakes() {
        let parker = Parker::new();
        parker.waker().wake_by_ref();
        assert!(parker.take_woken());
    }

    #[test]
    fn wake_wakes() {
        let parker = Parker::new();
        parker.waker().wake();
        assert!(parker.take_woken());
    }

    #[test]
    fn park_returns_after_an_earlier_wake_and_clears_it() {
        let parker = Parker::new();
        parker.waker().wake_by_ref();
        parker.park();
        assert!(!parker.take_woken());
        // Never slept, so later wakes must skip the notify.
        assert!(!parker.parked_probe()());
    }

    #[test]
    fn park_returns_when_woken_while_asleep() {
        let _deadline = deadline(DEADLINE);
        let parker = Parker::new();
        let waker = parker.waker();
        let parked = parker.parked_probe();
        thread::scope(|s| {
            s.spawn(move || {
                // Wake only once the parker sleeps, so the notify path is what releases it.
                wait_until(parked);
                waker.wake();
            });
            parker.park();
        });
        assert!(!parker.parked_probe()());
        // The wake was consumed: the next park sleeps until a later one.
        assert!(!parker.take_woken());
    }

    #[test]
    fn park_until_times_out_without_a_wake() {
        let parker = Parker::new();
        let start = Instant::now();
        parker.park_until(start + Duration::from_millis(20));
        assert!(start.elapsed() >= Duration::from_millis(20));
        // The parker left: no token, and wakes must not notify it.
        assert!(!parker.take_woken());
        assert!(!parker.parked_probe()());
    }

    #[test]
    fn park_until_a_past_deadline_returns_at_once() {
        let parker = Parker::new();
        let start = Instant::now();
        parker.park_until(start - Duration::from_millis(50));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(!parker.parked_probe()());
    }

    #[test]
    fn park_until_consumes_an_earlier_wake() {
        let parker = Parker::new();
        parker.waker().wake_by_ref();
        let start = Instant::now();
        parker.park_until(start + Duration::from_secs(60));
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(!parker.take_woken());
        assert!(!parker.parked_probe()());
    }

    #[test]
    fn park_until_a_past_deadline_still_consumes_a_wake() {
        let parker = Parker::new();
        parker.waker().wake_by_ref();
        parker.park_until(Instant::now() - Duration::from_millis(50));
        // The wake wins the tie: consumed, not left for the next park.
        assert!(!parker.take_woken());
    }

    #[test]
    fn park_until_returns_when_woken_while_asleep() {
        let _deadline = deadline(DEADLINE);
        let parker = Parker::new();
        let waker = parker.waker();
        let parked = parker.parked_probe();
        let start = Instant::now();
        thread::scope(|s| {
            s.spawn(move || {
                wait_until(parked);
                waker.wake();
            });
            parker.park_until(start + Duration::from_secs(60));
        });
        assert!(start.elapsed() < Duration::from_secs(1));
        assert!(!parker.parked_probe()());
        assert!(!parker.take_woken());
    }
}
