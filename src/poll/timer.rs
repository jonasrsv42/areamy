pub(crate) mod deadline;
mod guard;
mod key;
mod target;
mod timers;

pub use guard::TimerGuard;
pub(crate) use key::TimerKey;
pub(crate) use timers::Timers;

use crate::poll::graph::NodeId;
use target::Target;

use alloc::rc::Rc;
use core::task::Waker;
use std::time::Instant;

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
        self.node.timers.register(target, deadline)
    }

    /// The future is polled with `waker` from now on.
    fn retarget(&self, key: TimerKey, waker: &Waker) {
        // Usually it is the same one again, and then we save cloning it.
        let same = self.node.timers.check(key, |target| match target {
            Target::Node(_) => waker.will_wake(&self.node.home),
            Target::Branch(old) => waker.will_wake(old),
        });
        if same == Some(false) {
            self.node.timers.retarget(key, self.target(waker));
        }
    }

    /// Call off a timer. One that already fired is ignored.
    fn cancel(&self, key: TimerKey) {
        self.node.timers.cancel(key);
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
        self.node.timers.same(&other.node.timers)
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
    use crate::wake::mock::counting_waker;
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use core::cell::RefCell;
    use core::sync::atomic::Ordering;
    use core::time::Duration;

    fn past() -> Instant {
        Instant::now() - Duration::from_millis(50)
    }

    #[test]
    fn schedule_at_drives_consumer() {
        let _deadline = deadline(DEADLINE);
        let (mut consumer, local, _, _) = Scheduler::started(43);
        local.context(42).timer.schedule_at(past());
        // An expired deadline comes out as the node's id.
        assert_eq!(consumer.next(), 42);
    }

    #[test]
    fn a_dropped_guard_cancels_its_timer() {
        let (mut consumer, local, _, _) = Scheduler::started(4);
        drop(local.context(3).timer.arm(past()));
        assert!(consumer.woken().is_empty());
    }

    #[test]
    fn a_timer_wakes_whoever_polled_last() {
        let (mut consumer, local, _, _) = Scheduler::started(3);
        let (first, second) = (local.context(1), local.context(2));
        let (branch, woken) = counting_waker();

        let mut into_branch = first.timer.arm_for(&first.wake.sync, past());
        into_branch.wake_through(&branch.sync);
        assert!(consumer.woken().is_empty());
        assert_eq!(woken.load(Ordering::SeqCst), 1);

        let mut to_node = first.timer.arm_for(&branch.sync, past());
        to_node.wake_through(&second.wake.sync);
        assert_eq!(consumer.woken(), [2]);
        assert_eq!(woken.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_plain_await_is_woken_by_id() {
        let timers = Timers::new();
        let (home, woken) = counting_waker();
        let timer = Timer::new(7, home.sync.clone(), &timers);
        let _guard = timer.arm_for(&home.sync, past());
        let mut ids = Vec::new();
        timers.expire(|id| ids.push(id));
        assert_eq!(ids, [7]);
        assert_eq!(woken.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn the_waker_of_a_branch_may_use_the_timers() {
        thread_local! {
            static TIMER: RefCell<Option<Timer>> = const { RefCell::new(None) };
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
