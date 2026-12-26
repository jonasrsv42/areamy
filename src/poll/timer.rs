mod alarm;
mod deadline;
mod key;

pub(crate) use alarm::Alarm;

use deadline::DeadlineHeap;
use key::TimerKey;

use alloc::rc::Rc;
use core::cell::RefCell;
use core::task::Waker;
use std::time::Instant;

/// All the timers of one poll thread. Clones share them, and so do the nodes of the thread.
#[derive(Clone)]
pub(crate) struct Timers {
    /// It is borrowed for one call at a time and runs none of the user's code meanwhile, so borrows
    /// never overlap. A waker can be the user's code, also when we clone or drop it, so we do that
    /// outside of the borrow.
    //
    // TODO: keep `cx.local_waker()` instead, once std has it on stable (`local_waker`). A timer on
    // this thread then wakes without the atomics of a waker that is made for other threads.
    heap: Rc<RefCell<DeadlineHeap<Waker>>>,
}

impl Timers {
    pub(crate) fn new() -> Self {
        Self {
            heap: Rc::new(RefCell::new(DeadlineHeap::new())),
        }
    }

    /// A future that is ready at `deadline`.
    pub(crate) fn alarm(&self, deadline: Instant) -> Alarm {
        Alarm::new(self.clone(), deadline)
    }

    /// When the next timer is due.
    pub(crate) fn earliest(&self) -> Option<Instant> {
        self.heap.borrow_mut().peek()
    }

    /// Wakes everyone whose timer has expired, earliest first. This can run the user's code.
    pub(crate) fn expire(&self) {
        // `earliest` throws away dead entries, so we only read the clock when there is a live one.
        if self.earliest().is_some() {
            self.expire_by(Instant::now());
        }
    }

    /// [Self::expire] for those due by `now`.
    pub(crate) fn expire_by(&self, now: Instant) {
        while let Some(waker) = self.pop(now) {
            waker.wake();
        }
    }

    /// A call of its own, so that the borrow ends before we wake.
    fn pop(&self, now: Instant) -> Option<Waker> {
        self.heap.borrow_mut().pop(now)
    }

    pub(super) fn register(&self, waker: Waker, deadline: Instant) -> TimerKey {
        self.heap.borrow_mut().register(waker, deadline)
    }

    /// Wake `waker` instead, from now on.
    fn retarget(&self, key: TimerKey, waker: &Waker) {
        // Usually it is the same one again, and then we save cloning it. This only compares
        // pointers, so it runs none of the user's code.
        let same = |old: &Waker| old.will_wake(waker);
        if self.heap.borrow().target(key).is_some_and(same) {
            return;
        }
        let waker = waker.clone();
        // Named, so that it is dropped after the borrow has ended.
        let _old = self.heap.borrow_mut().retarget(key, waker);
    }

    /// Call off a timer. One that already fired is ignored.
    fn cancel(&self, key: TimerKey) {
        // Named, so that it is dropped after the borrow has ended.
        let _waker = self.heap.borrow_mut().cancel(key);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll;
    use crate::poll::scheduler::Scheduler;
    use crate::tests::support::allocations;
    use crate::wake::mock::counting_waker;
    use alloc::sync::Arc;
    use alloc::task::Wake;
    use core::cell::RefCell;
    use core::future::Future;
    use core::pin::Pin;
    use core::sync::atomic::Ordering;
    use core::task::{Context, Poll};
    use core::time::Duration;
    use std::thread;

    fn past() -> Instant {
        Instant::now() - Duration::from_millis(50)
    }

    fn soon() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn arm(timers: &Timers, waker: &Waker) -> Alarm {
        let mut alarm = timers.alarm(soon());
        assert!(poll(&mut alarm, waker).is_pending());
        alarm
    }

    fn poll(alarm: &mut Alarm, waker: &Waker) -> Poll<()> {
        Pin::new(alarm).poll(&mut Context::from_waker(waker))
    }

    /// Everything due by [soon] fires.
    fn expire(timers: &Timers) {
        timers.expire_by(soon());
    }

    #[test]
    fn an_alarm_wakes_whoever_polled_last() {
        let (mut consumer, local, _, _) = Scheduler::started(2);
        let node = local.context(1);
        let (branch, woken) = counting_waker();

        let mut into_branch = arm(&node.timers, &node.wake.sync);
        assert!(poll(&mut into_branch, &branch.sync).is_pending());
        expire(&node.timers);
        assert!(consumer.woken().is_empty());
        assert_eq!(woken.load(Ordering::SeqCst), 1);

        let mut to_node = arm(&node.timers, &branch.sync);
        assert!(poll(&mut to_node, &node.wake.sync).is_pending());
        expire(&node.timers);
        assert_eq!(consumer.woken(), [1]);
        assert_eq!(woken.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn a_plain_await_allocates_nothing() {
        let (mut consumer, local, _, _) = Scheduler::started(1);
        let node = local.context(0);
        // Makes room in the heap.
        drop(arm(&node.timers, &node.wake.sync));
        assert_eq!(node.timers.earliest(), None);
        let made = allocations();
        let mut alarm = arm(&node.timers, &node.wake.sync);
        assert!(poll(&mut alarm, &node.wake.sync).is_pending());
        assert_eq!(allocations(), made);
        expire(&node.timers);
        assert_eq!(consumer.woken(), [0]);
    }

    #[test]
    fn a_waker_may_use_the_timers() {
        thread_local! {
            static CX: RefCell<Option<poll::Context>> = const { RefCell::new(None) };
        }
        struct Reentrant;
        impl Reentrant {
            fn schedule() {
                // Skipped once the thread is gone, where a panic would abort.
                let _ = CX.try_with(|cx| cx.borrow().as_ref().unwrap().wake_at(past()));
            }
        }
        impl Wake for Reentrant {
            fn wake(self: Arc<Self>) {
                Self::schedule();
            }
        }
        impl Drop for Reentrant {
            fn drop(&mut self) {
                // A second panic would abort instead of failing the test.
                if !thread::panicking() {
                    Self::schedule();
                }
            }
        }

        let (mut consumer, local, _, _) = Scheduler::started(1);
        let cx = local.context(0);
        let timers = cx.timers.clone();
        CX.set(Some(cx));
        let arm = || arm(&timers, &Arc::new(Reentrant).into());

        // Each would panic if the timers were still borrowed.
        let _fires = arm();
        expire(&timers);
        assert_eq!(consumer.woken(), [0]);
        drop(arm());
        assert_eq!(consumer.woken(), [0]);
        let mut moved = arm();
        assert!(poll(&mut moved, Waker::noop()).is_pending());
        assert_eq!(consumer.woken(), [0]);
    }
}
