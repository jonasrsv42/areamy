use crate::poll::timer::Timer;
use crate::wake;

/// How a node gets polled again. We `wake` it when something has happened, or ask the `timer` to
/// poll it at a deadline.
///
/// Every clone wakes the same node. The [Context] stays on the poll thread, so to be woken from
/// another thread hand out `wake.sync`.
#[derive(Clone)]
pub struct Context {
    pub wake: wake::Waker,
    pub timer: Timer,
}

/// Mocks for tests. Other crates get them with the `testing` feature, which should only be enabled
/// from `[dev-dependencies]`.
#[cfg(any(test, feature = "testing"))]
pub mod mock {
    use super::Context;
    use crate::poll::timer::mock::noop_timer;
    use crate::wake::mock::noop_waker;

    /// Its wakes do nothing and its timer never fires.
    pub fn noop_context() -> Context {
        Context {
            wake: noop_waker(),
            timer: noop_timer(),
        }
    }
}
