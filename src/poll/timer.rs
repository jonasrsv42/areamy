pub(crate) mod deadline;
mod guard;
mod key;

pub use guard::TimerGuard;
pub(crate) use key::TimerKey;

use crate::poll::graph::NodeId;
use deadline::DeadlineHeap;

use alloc::rc::Rc;
use core::cell::RefCell;
use std::time::Instant;

/// All the timers of one poll thread, in one heap.
///
/// It is borrowed for one call at a time and runs none of the user's code meanwhile, so borrows
/// never overlap. For the same reason the `wake` given to [Self::expire] must not touch the timers,
/// since the heap is still borrowed.
#[derive(Clone)]
pub(crate) struct Timers {
    heap: Rc<RefCell<DeadlineHeap>>,
}

impl Timers {
    pub(crate) fn new() -> Self {
        Self {
            heap: Rc::new(RefCell::new(DeadlineHeap::new())),
        }
    }

    /// When the next timer is due.
    pub(crate) fn earliest(&self) -> Option<Instant> {
        self.heap.borrow_mut().peek()
    }

    /// Calls `wake` for the node of each expired timer, earliest first.
    pub(crate) fn expire(&self, mut wake: impl FnMut(NodeId)) {
        let mut heap = self.heap.borrow_mut();
        // `peek` drops dead entries: only a live one is worth a clock read.
        if heap.peek().is_some() {
            let now = Instant::now();
            while let Some(id) = heap.pop(now) {
                wake(id);
            }
        }
    }
}

/// An alarm clock for one node. Ask it to be polled again at some instant.
#[derive(Clone)]
pub struct Timer {
    id: NodeId,
    timers: Timers,
}

impl Timer {
    pub(crate) fn new(id: NodeId, timers: &Timers) -> Self {
        Self {
            id,
            timers: timers.clone(),
        }
    }

    /// Poll the node again at `deadline`.
    pub fn schedule_at(&self, deadline: Instant) {
        self.register(deadline);
    }

    /// As [Self::schedule_at], but dropping the guard calls it off.
    #[must_use = "dropping the guard cancels the timer"]
    pub fn arm(&self, deadline: Instant) -> TimerGuard {
        TimerGuard::new(self.clone(), self.register(deadline))
    }

    fn register(&self, deadline: Instant) -> TimerKey {
        self.timers.heap.borrow_mut().register(self.id, deadline)
    }

    /// Call off a timer. One that already fired is ignored.
    pub(crate) fn cancel(&self, key: TimerKey) {
        self.timers.heap.borrow_mut().cancel(key);
    }

    /// Do both poll the same node? The id can't tell alone, since a poll thread that runs inside
    /// another numbers its nodes from 0 too.
    #[cfg(any(test, debug_assertions))]
    pub(crate) fn same_target(&self, other: &Timer) -> bool {
        self.id == other.id && Rc::ptr_eq(&self.timers.heap, &other.timers.heap)
    }
}

/// Timer mocks for tests — this crate's, and downstream crates' via the `testing` feature
/// (enable from `[dev-dependencies]` only).
#[cfg(any(test, feature = "testing"))]
pub mod mock {
    use super::{Timer, Timers};

    /// A timer on a heap nobody drains: deadlines register, nothing fires.
    pub fn noop_timer() -> Timer {
        Timer::new(0, &Timers::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::scheduler::Scheduler;
    use crate::tests::support::{DEADLINE, deadline};
    use core::time::Duration;

    #[test]
    fn schedule_at_drives_consumer() {
        let _deadline = deadline(DEADLINE);
        let (mut consumer, local, _, _) = Scheduler::started(43);
        local
            .context(42)
            .timer
            .schedule_at(Instant::now() - Duration::from_millis(50));
        // An expired deadline comes out as the node's id.
        assert_eq!(consumer.next(), 42);
    }

    #[test]
    fn a_dropped_guard_cancels_its_timer() {
        let (mut consumer, local, _, _) = Scheduler::started(4);
        drop(
            local
                .context(3)
                .timer
                .arm(Instant::now() - Duration::from_millis(50)),
        );
        assert!(consumer.woken().is_empty());
    }

    #[test]
    fn same_target_needs_same_node_and_heap() {
        let timers = Timers::new();
        let timer = Timer::new(1, &timers);
        assert!(timer.same_target(&Timer::new(1, &timers)));
        assert!(!timer.same_target(&Timer::new(2, &timers)));
        assert!(!timer.same_target(&Timer::new(1, &Timers::new())));
    }
}
