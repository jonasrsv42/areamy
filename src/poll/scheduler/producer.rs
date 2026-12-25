use super::treiber::TreiberStack;
use crate::poll::graph::NodeId;

use alloc::sync::Arc;
use alloc::task::Wake;
use core::task;

/// Wakes nodes from any thread. The poll thread may be asleep, so we wake that too.
#[derive(Clone)]
pub(crate) struct Producer {
    pub(super) stack: Arc<TreiberStack>,
    /// Ends the sleep of the poll thread.
    pub(super) unpark: task::Waker,
}

impl Producer {
    /// Push `id` and wake the consumer, every time.
    ///
    /// It isn't enough that the push which found the stack empty wakes. Its thread may be preempted
    /// before it does, and every id pushed after it would wait for that thread to get its turn
    /// again.
    #[inline]
    pub(crate) fn push(&self, id: NodeId) {
        self.stack.push(id);
        self.unpark.wake_by_ref();
    }

    /// The waker of `id` for other threads.
    pub(crate) fn waker(&self, id: NodeId) -> task::Waker {
        task::Waker::from(Arc::new(Waker {
            id,
            producer: self.clone(),
        }))
    }
}

/// Wakes a node from any thread.
struct Waker {
    id: NodeId,
    producer: Producer,
}

impl Wake for Waker {
    #[inline]
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    #[inline]
    fn wake_by_ref(self: &Arc<Self>) {
        self.producer.push(self.id);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::wake::Parker;
    use core::sync::atomic::{AtomicUsize, Ordering};

    /// Stands in for the parker: takes when woken, as the consumer would.
    struct Witness {
        stack: Arc<TreiberStack>,
        taken: AtomicUsize,
    }

    impl Wake for Witness {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            let mut cursor = self.stack.take();
            if let Some(id) = self.stack.next(&mut cursor) {
                self.taken.store(id, Ordering::SeqCst);
            }
        }
    }

    fn started(n: usize, unpark: task::Waker) -> Producer {
        let stack = Arc::new(TreiberStack::new());
        stack.init(n);
        Producer { stack, unpark }
    }

    /// Push, then wake: a consumer woken first could find nothing and sleep on it.
    #[test]
    fn a_wake_finds_its_id_pushed() {
        let stack = Arc::new(TreiberStack::new());
        stack.init(8);
        let witness = Arc::new(Witness {
            stack: stack.clone(),
            taken: AtomicUsize::new(0),
        });
        let producer = Producer {
            stack,
            unpark: task::Waker::from(witness.clone()),
        };
        producer.push(3);
        assert_eq!(witness.taken.load(Ordering::SeqCst), 3);
    }

    /// First, linked and coalesced alike.
    #[test]
    fn every_push_wakes_the_parker() {
        let parker = Parker::new();
        let producer = started(8, parker.waker());
        for id in [1, 2, 1] {
            producer.push(id);
            assert!(parker.take_woken(), "push of {id}");
        }
    }

    #[test]
    fn a_nodes_waker_pushes_its_id_and_wakes_the_parker() {
        let parker = Parker::new();
        let producer = started(8, parker.waker());
        let waker = producer.waker(5);
        waker.wake_by_ref();
        assert!(parker.take_woken());
        waker.wake();
        let mut walk = producer.stack.take();
        assert_eq!(producer.stack.next(&mut walk), Some(5));
        assert_eq!(producer.stack.next(&mut walk), None);
    }
}
