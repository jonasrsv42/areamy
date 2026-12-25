use super::TimerKey;
use super::deadline::DeadlineHeap;
use super::target::Target;
use crate::poll::graph::NodeId;

use alloc::rc::Rc;
use core::cell::RefCell;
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
    ///
    /// The waker of a branch is the user's code, and here it runs between polls. It can push nodes
    /// too, so take the stack after this, then we see whatever was pushed.
    pub(crate) fn expire(&self, wake: impl FnMut(NodeId)) {
        // `earliest` throws away dead entries, so we only read the clock when there is a live one.
        if self.earliest().is_some() {
            self.expire_by(Instant::now(), wake);
        }
    }

    /// [Self::expire] for those due by `now`.
    pub(crate) fn expire_by(&self, now: Instant, mut wake: impl FnMut(NodeId)) {
        while let Some(target) = self.pop(now) {
            match target {
                Target::Node(id) => wake(id),
                Target::Branch(waker) => waker.wake(),
            }
        }
    }

    /// A call of its own, so that the borrow ends before we wake.
    fn pop(&self, now: Instant) -> Option<Target> {
        self.heap.borrow_mut().pop(now)
    }

    pub(super) fn register(&self, target: Target, deadline: Instant) -> TimerKey {
        self.heap.borrow_mut().register(target, deadline)
    }

    /// Ask `check` about the target of a timer. `None` if the timer already ended. We are borrowed
    /// meanwhile, so it must not run any of the user's code.
    pub(super) fn check(&self, key: TimerKey, check: impl FnOnce(&Target) -> bool) -> Option<bool> {
        self.heap.borrow().target(key).map(check)
    }

    pub(super) fn retarget(&self, key: TimerKey, target: Target) {
        let old = self.heap.borrow_mut().retarget(key, target);
        drop(old);
    }

    pub(super) fn cancel(&self, key: TimerKey) {
        let target = self.heap.borrow_mut().cancel(key);
        drop(target);
    }

    /// True if both are the timers of the same poll thread.
    #[cfg(any(test, debug_assertions))]
    pub(super) fn same(&self, other: &Self) -> bool {
        Rc::ptr_eq(&self.heap, &other.heap)
    }
}
