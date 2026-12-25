//! Wakers are the currency of scheduling, as [Message](crate::message::Message) is the currency of
//! dataflow.

mod parker;

pub(crate) use parker::Parker;

use alloc::rc::Rc;

/// [`LocalWake`] wakes something on our own thread.
///
/// We wake by reference because our wakers are stored and woken many times. This makes us diverge a
/// bit from Std, where `wake` consumes the waker, but it saves a refcount on each wake.
pub trait LocalWake {
    fn wake(&self);
}

/// Handle to a [LocalWake] that is cheap to clone.
#[derive(Clone)]
pub struct LocalWaker {
    inner: Rc<dyn LocalWake>,
}

impl LocalWaker {
    pub fn new(wake: impl LocalWake + 'static) -> Self {
        Self {
            inner: Rc::new(wake),
        }
    }

    pub fn wake(&self) {
        self.inner.wake();
    }

    /// True if `other` is a clone of this waker. Two wakers that are made separately don't match,
    /// even if they happen to do the same thing.
    pub fn will_wake(&self, other: &LocalWaker) -> bool {
        Rc::ptr_eq(&self.inner, &other.inner)
    }
}

/// Two ways to wake the same thing. `local` is the cheap one but it has to stay on our thread,
/// `sync` can go anywhere so that is the one for I/O and standard futures.
#[derive(Clone)]
pub struct Waker {
    pub sync: core::task::Waker,
    pub local: LocalWaker,
}

/// Shared [LocalWake] mocks for tests — this crate's, and downstream crates' via the
/// `testing` feature (enable from `[dev-dependencies]` only).
#[cfg(any(test, feature = "testing"))]
pub mod mock {
    use super::{LocalWake, LocalWaker, Waker};

    use alloc::rc::Rc;
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use core::cell::Cell;
    use core::sync::atomic::{AtomicUsize, Ordering};

    struct MockWake<F>(F);

    impl<F: Fn()> LocalWake for MockWake<F> {
        fn wake(&self) {
            (self.0)();
        }
    }

    pub fn local_waker(on_wake: impl Fn() + 'static) -> LocalWaker {
        LocalWaker::new(MockWake(on_wake))
    }

    pub fn noop_local_waker() -> LocalWaker {
        local_waker(|| {})
    }

    /// The flag is set by `wake()`.
    pub fn tracking_local_waker() -> (LocalWaker, Rc<Cell<bool>>) {
        let woken = Rc::new(Cell::new(false));
        let flag = woken.clone();
        (local_waker(move || flag.set(true)), woken)
    }

    /// The counter goes up on each `wake()`.
    pub fn counting_local_waker() -> (LocalWaker, Rc<Cell<usize>>) {
        let count = Rc::new(Cell::new(0));
        let counter = count.clone();
        (local_waker(move || counter.set(counter.get() + 1)), count)
    }

    struct CountingWake(Arc<AtomicUsize>);

    impl Wake for CountingWake {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    /// The counter goes up on each wake of the sync half, waking the local half does nothing.
    pub fn counting_waker() -> (Waker, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        let waker = Waker {
            sync: core::task::Waker::from(Arc::new(CountingWake(count.clone()))),
            local: noop_local_waker(),
        };
        (waker, count)
    }

    pub fn noop_waker() -> Waker {
        Waker {
            sync: core::task::Waker::noop().clone(),
            local: noop_local_waker(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::mock::noop_local_waker;

    #[test]
    fn will_wake_holds_for_a_clone_only() {
        let waker = noop_local_waker();
        assert!(waker.will_wake(&waker.clone()));
        assert!(!waker.will_wake(&noop_local_waker()));
    }
}
