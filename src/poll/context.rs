use crate::poll::timer::Timers;
use crate::wake;

/// How a node gets polled again. We `wake` it when something has happened.
///
/// Every clone wakes the same node. The [Context] stays on the poll thread, so to be woken from
/// another thread hand out `wake.sync`.
#[derive(Clone)]
pub struct Context {
    pub wake: wake::Waker,
    pub(crate) timers: Timers,
}

#[cfg(test)]
impl Context {
    /// Wakes the node at `deadline`, without an alarm to keep.
    pub(crate) fn wake_at(&self, deadline: std::time::Instant) {
        self.timers.register(self.wake.sync.clone(), deadline);
    }
}

/// Mocks for tests. Other crates get them with the `testing` feature, which should only be enabled
/// from `[dev-dependencies]`.
#[cfg(any(test, feature = "testing"))]
pub mod mock {
    use super::Context;
    use crate::poll::timer::Timers;
    use crate::wake::mock::noop_waker;

    /// Its wakes do nothing.
    pub fn noop_context() -> Context {
        Context {
            wake: noop_waker(),
            timers: Timers::new(),
        }
    }
}
