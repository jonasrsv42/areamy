//! Hands the poll thread its woken nodes, a batch at a time.
//!
//! A batch is everything woken since the last one, newest first and each node at most once. Expired
//! timers wake between batches. A node that wakes itself waits for the next batch, so nobody
//! starves.

use super::treiber::{Link, TreiberStack};
use crate::poll::graph::NodeId;
use crate::poll::timer::Timers;
use crate::wake::Parker;

use alloc::sync::Arc;

/// The consumer while we don't know how many nodes there are. We only do once the graph is built.
pub(crate) struct Uninit {
    consumer: Consumer,
}

impl Uninit {
    pub(super) fn new(stack: Arc<TreiberStack>, timers: Timers, parker: Parker) -> Self {
        Self {
            consumer: Consumer {
                stack,
                batch: Link::NONE,
                timers,
                parker,
            },
        }
    }

    /// Makes room for nodes `0..n` and wakes them all, so that each is polled once at the start.
    pub(crate) fn init(self, n: usize) -> Consumer {
        let consumer = self.consumer;
        consumer.stack.init(n);
        // Last to first, so the first batch runs in id order.
        for id in (0..n).rev() {
            consumer.stack.push(id);
        }
        consumer
    }
}

pub(crate) struct Consumer {
    /// The ids of the woken nodes. Any thread can push here.
    stack: Arc<TreiberStack>,
    /// What is left of the batch we are going through.
    batch: Link,
    /// Expired ones wake between batches.
    timers: Timers,
    /// Where we sleep when no node is woken. Every push from another thread ends the sleep.
    ///
    /// Local pushes and new timers don't. They are made on this very thread, which is then awake.
    /// This is only sound because [Local](super::Local), its wakers and timers, and the consumer
    /// are `!Send` and hence stay on one thread. A local push during a park would never be served.
    parker: Parker,
}

impl Consumer {
    pub(crate) fn timers(&self) -> &Timers {
        &self.timers
    }

    /// The next id to poll. Sleeps while there is none.
    #[allow(clippy::should_implement_trait)]
    pub(crate) fn next(&mut self) -> NodeId {
        loop {
            if let Some(id) = self.try_next() {
                return id;
            }
            // Sleep until the next timer at most.
            match self.timers.earliest() {
                Some(deadline) => self.parker.park_until(deadline),
                None => self.parker.park(),
            }
        }
    }

    /// The next id to poll, or `None` when [Self::next] would sleep.
    fn try_next(&mut self) -> Option<NodeId> {
        if let Some(id) = self.stack.next(&mut self.batch) {
            return Some(id);
        }
        // The expired ones wake right before we take, so they come first in the next batch.
        self.timers.expire();
        self.batch = self.stack.take();
        self.stack.next(&mut self.batch)
    }
}

#[cfg(test)]
impl Consumer {
    /// All that [Self::next] gives before it would sleep. Panics if it keeps finding more.
    pub(crate) fn woken(&mut self) -> Vec<NodeId> {
        const ENDLESS: usize = 1 << 16;
        let ids: Vec<_> = core::iter::from_fn(|| self.try_next())
            .take(ENDLESS)
            .collect();
        assert!(ids.len() < ENDLESS, "never parks");
        ids
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::scheduler::tests::falls_asleep;
    use crate::poll::scheduler::{Local, Producer, Scheduler};
    use crate::tests::support::{DEADLINE, deadline};
    use alloc::task::Wake;
    use core::task::Waker;
    use core::time::Duration;
    use std::sync::{Mutex, mpsc};
    use std::thread;
    use std::time::Instant;

    const BITS: usize = usize::BITS as usize;

    /// The consumer before init; the graph's local half; a producer.
    fn unstarted() -> (Uninit, Local, Producer) {
        let scheduler = Scheduler::new();
        let producer = scheduler.producer().clone();
        let (uninit, local) = scheduler.local();
        (uninit, local, producer)
    }

    /// As a local waker pushes.
    fn wake(s: &Consumer, id: NodeId) {
        s.stack.push(id);
    }

    fn past() -> Instant {
        Instant::now() - Duration::from_millis(50)
    }

    // ---- local and remote wakes ----

    #[test]
    fn local_and_remote_wakes_come_out_newest_first() {
        let (mut s, _, producer, _) = Scheduler::started(4);
        producer.push(0);
        wake(&s, 2);
        wake(&s, 1);
        assert_eq!(s.woken(), [1, 2, 0]);
    }

    #[test]
    fn a_one_id_graph_takes_remote_wakes() {
        let (mut s, _, producer, _) = Scheduler::started(1);
        producer.push(0);
        assert_eq!(s.woken(), [0]);
    }

    #[test]
    fn a_remote_wake_of_an_id_still_queued_polls_it_once() {
        let (mut s, _, producer, _) = Scheduler::started(4);
        wake(&s, 3);
        assert_eq!(s.try_next(), Some(3));
        // Queued: the remote wake coalesces.
        wake(&s, 1);
        producer.push(1);
        assert_eq!(s.woken(), [1]);
    }

    /// Covered by init's first poll of every id, not polled twice.
    #[test]
    fn a_remote_wake_before_init_is_covered_by_the_first_batch() {
        let (uninit, _, producer) = unstarted();
        producer.push(1);
        let mut s = uninit.init(3);
        assert_eq!(s.woken(), [0, 1, 2]);
        producer.push(1);
        assert_eq!(s.woken(), [1]);
    }

    /// The wake finds the nodes: pushed first, so out last, and signalled.
    #[test]
    fn a_remote_wake_between_the_nodes_and_the_first_pushes_is_first() {
        let (uninit, _, producer) = unstarted();
        let mut s = uninit.consumer;
        s.stack.init(3);
        producer.push(1);
        for id in (0..3).rev() {
            s.stack.push(id);
        }
        assert_eq!(s.woken(), [0, 2, 1]);
        assert!(s.parker.take_woken());
    }

    #[test]
    fn next_parks_until_a_remote_wake() {
        let _deadline = deadline(DEADLINE);
        let (mut s, _, producer, parked) = Scheduler::started(8);
        let handle = thread::spawn(move || {
            // Once it sleeps, so this wake is what releases it.
            let slept = falls_asleep(parked);
            producer.push(7);
            slept
        });
        assert_eq!(s.next(), 7);
        assert!(handle.join().unwrap(), "never parked");
    }

    #[test]
    fn next_parks_for_real_after_a_stale_token() {
        let _deadline = deadline(DEADLINE);
        let (mut s, _, producer, parked) = Scheduler::started(8);
        // Taken while awake: the token is left stale.
        producer.push(1);
        assert_eq!(s.next(), 1);
        let handle = thread::spawn(move || {
            // The stale token costs one empty take; the next park sleeps.
            let slept = falls_asleep(parked);
            producer.push(2);
            slept
        });
        assert_eq!(s.next(), 2);
        assert!(handle.join().unwrap(), "never parked");
    }

    /// The first producer is preempted between its push and its wake, as a low-priority task
    /// would be: a later push's own wake serves both ids.
    #[test]
    fn a_wake_never_waits_on_a_stalled_first_producer() {
        struct Stalled {
            pushed: Mutex<mpsc::Sender<()>>,
            resume: Mutex<mpsc::Receiver<()>>,
        }
        impl Wake for Stalled {
            fn wake(self: Arc<Self>) {
                self.wake_by_ref();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                let _ = self.pushed.lock().map(|tx| tx.send(()));
                let _ = self.resume.lock().map(|rx| rx.recv());
            }
        }
        let _deadline = deadline(DEADLINE);
        let (mut s, _, fast, parked) = Scheduler::started(8);
        let (pushed, landed) = mpsc::channel();
        let (resume, stalled) = mpsc::channel();
        let slow = Producer {
            stack: fast.stack.clone(),
            unpark: Waker::from(Arc::new(Stalled {
                pushed: Mutex::new(pushed),
                resume: Mutex::new(stalled),
            })),
        };
        let pusher = thread::spawn(move || {
            let slept = falls_asleep(parked);
            let low = thread::spawn(move || slow.push(3));
            landed.recv().unwrap();
            fast.push(5);
            (low, slept)
        });
        assert_eq!((s.next(), s.next()), (5, 3));
        resume.send(()).unwrap();
        let (low, slept) = pusher.join().unwrap();
        low.join().unwrap();
        assert!(slept, "never parked");
    }

    // ---- timers ----

    /// Pushed in deadline order (each `past()` is later), so out in reverse.
    #[test]
    fn every_expired_timer_comes_out_once() {
        let (mut s, local, _, _) = Scheduler::started(4);
        for id in [3, 1, 2, 1] {
            local.context(id).wake_at(past());
        }
        assert_eq!(s.woken(), [2, 1, 3]);
    }

    #[test]
    fn timers_and_local_work_do_not_starve_each_other() {
        let (mut s, local, _, _) = Scheduler::started(4);
        // Each poll of 0 wakes it again, and each poll of 3 arms a timer that is already due.
        let again = |s: &Consumer, id| match id {
            0 => wake(s, 0),
            _ => local.context(3).wake_at(past()),
        };
        again(&s, 0);
        again(&s, 3);
        let polled = [(); 4].map(|()| {
            let id = s.try_next().unwrap();
            again(&s, id);
            id
        });
        assert_eq!(polled, [3, 0, 3, 0]);
    }

    #[test]
    fn a_timed_park_yields_to_a_remote_wake() {
        let _deadline = deadline(DEADLINE);
        let (mut s, local, producer, parked) = Scheduler::started(BITS + 3);
        let due = Instant::now() + Duration::from_secs(60);
        local.context(1).wake_at(due);
        let handle = thread::spawn(move || {
            // Once it sleeps, so this wake is what releases it.
            let slept = falls_asleep(parked);
            producer.push(BITS + 1);
            slept
        });
        assert_eq!(s.next(), BITS + 1);
        assert!(handle.join().unwrap(), "never parked");
        // Out early, the timer still armed.
        assert_eq!(s.timers.earliest(), Some(due));
    }
}
