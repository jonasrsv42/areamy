pub(crate) mod deadline;
mod guard;
mod key;
mod target;

pub use guard::TimerGuard;
pub(crate) use key::TimerKey;

use crate::poll::graph::NodeId;
use deadline::DeadlineHeap;
use target::Target;

use alloc::rc::Rc;
use core::cell::RefCell;
use core::task::Waker;
use std::time::Instant;

/// All the timers of one poll thread, in one heap.
///
/// It is borrowed for one call at a time and runs none of the user's code meanwhile, so borrows
/// never overlap. The waker of a branch is the user's code, also when we clone or drop it, so we do
/// that outside of the borrow.
#[derive(Clone)]
pub(crate) struct Timers {
    heap: Rc<RefCell<DeadlineHeap<Target>>>,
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

    /// Wakes the target of each expired timer, earliest first. For a node that is a call to `wake`.
    pub(crate) fn expire(&self, mut wake: impl FnMut(NodeId)) {
        // `earliest` throws away dead entries, so we only read the clock when there is a live one.
        if self.earliest().is_some() {
            let now = Instant::now();
            while let Some(target) = self.pop(now) {
                match target {
                    Target::Node(id) => wake(id),
                    Target::Branch(waker) => waker.wake(),
                }
            }
        }
    }

    /// A call of its own, so that the borrow ends before we wake.
    fn pop(&self, now: Instant) -> Option<Target> {
        self.heap.borrow_mut().pop(now)
    }
}

/// Gets one node polled again at a later time.
#[derive(Clone)]
pub struct Timer {
    /// We clone the timer for every poll. The [Rc] saves us from cloning the waker, whose count is
    /// atomic.
    node: Rc<Node>,
}

struct Node {
    id: NodeId,
    /// What its futures are polled with, unless they are in a combinator that has its own wakers.
    home: Waker,
    timers: Timers,
}

impl Timer {
    pub(crate) fn new(id: NodeId, home: Waker, timers: &Timers) -> Self {
        Self {
            node: Rc::new(Node {
                id,
                home,
                timers: timers.clone(),
            }),
        }
    }

    /// Poll the node again at `deadline`.
    pub fn schedule_at(&self, deadline: Instant) {
        self.register(Target::Node(self.node.id), deadline);
    }

    /// Poll the node again at `deadline`, unless the guard is dropped before that.
    #[must_use = "dropping the guard cancels the timer"]
    pub fn arm(&self, deadline: Instant) -> TimerGuard {
        let key = self.register(Target::Node(self.node.id), deadline);
        TimerGuard::new(self.clone(), key)
    }

    /// [Self::arm] for a future that is polled with `waker`, which may be that of a branch.
    pub(crate) fn arm_for(&self, waker: &Waker, deadline: Instant) -> TimerGuard {
        let key = self.register(self.target(waker), deadline);
        TimerGuard::new(self.clone(), key)
    }

    /// Who to wake for a future that is polled with `waker`.
    fn target(&self, waker: &Waker) -> Target {
        // This only compares pointers, so it is true for every clone of the node's waker.
        if waker.will_wake(&self.node.home) {
            Target::Node(self.node.id)
        } else {
            Target::Branch(waker.clone())
        }
    }

    fn register(&self, target: Target, deadline: Instant) -> TimerKey {
        self.node
            .timers
            .heap
            .borrow_mut()
            .register(target, deadline)
    }

    /// The future is polled with `waker` from now on.
    fn retarget(&self, key: TimerKey, waker: &Waker) {
        let target = self.target(waker);
        let old = self.node.timers.heap.borrow_mut().retarget(key, target);
        drop(old);
    }

    /// Call off a timer. One that already fired is ignored.
    fn cancel(&self, key: TimerKey) {
        let target = self.node.timers.heap.borrow_mut().cancel(key);
        drop(target);
    }

    /// True if both poll the same node. The id alone can't tell, since a poll thread that runs
    /// inside another numbers its nodes from 0 too.
    #[cfg(test)]
    pub(crate) fn same_target(&self, other: &Timer) -> bool {
        self.node.id == other.node.id && self.same_thread(other)
    }

    /// True if both belong to the same poll thread.
    #[cfg(any(test, debug_assertions))]
    pub(crate) fn same_thread(&self, other: &Timer) -> bool {
        Rc::ptr_eq(&self.node.timers.heap, &other.node.timers.heap)
    }
}

/// Mocks for tests. Other crates get them with the `testing` feature, which should only be enabled
/// from `[dev-dependencies]`.
#[cfg(any(test, feature = "testing"))]
pub mod mock {
    use super::{Timer, Timers};
    use core::task::Waker;

    /// It takes deadlines but never fires.
    pub fn noop_timer() -> Timer {
        Timer::new(0, Waker::noop().clone(), &Timers::new())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::scheduler::Scheduler;
    use crate::tests::support::{DEADLINE, deadline};
    use alloc::sync::Arc;
    use alloc::task::Wake;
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
        let on = |id, timers| Timer::new(id, Waker::noop().clone(), timers);
        let timer = on(1, &timers);
        assert!(timer.same_target(&on(1, &timers)));
        assert!(!timer.same_target(&on(2, &timers)));
        assert!(!timer.same_target(&on(1, &Timers::new())));
    }

    #[test]
    fn the_waker_of_a_branch_may_use_the_timers() {
        thread_local! {
            static TIMER: RefCell<Option<Timer>> = const { RefCell::new(None) };
        }
        fn past() -> Instant {
            Instant::now() - Duration::from_millis(50)
        }
        struct Reentrant;
        impl Reentrant {
            fn schedule() {
                TIMER.with_borrow(|timer| timer.as_ref().unwrap().schedule_at(past()));
            }
        }
        impl Wake for Reentrant {
            fn wake(self: Arc<Self>) {
                Self::schedule();
            }
        }
        impl Drop for Reentrant {
            fn drop(&mut self) {
                Self::schedule();
            }
        }

        let (mut consumer, local, _, _) = Scheduler::started(1);
        let timer = local.context(0).timer;
        TIMER.set(Some(timer.clone()));
        let arm = || timer.arm_for(&Arc::new(Reentrant).into(), past());

        // Each would panic if the timers were still borrowed.
        let _fires = arm();
        assert_eq!(consumer.woken(), [0]);
        drop(arm());
        assert_eq!(consumer.woken(), [0]);
        let mut retargeted = arm();
        retargeted.wake_through(Waker::noop());
        assert_eq!(consumer.woken(), [0]);
    }
}
