//! Decides which node the poll thread polls next. Wakers push the ids of their nodes from any
//! thread. The poll thread takes them all at once, and sleeps when there are none.
//!
//! It starts in steps since wakers are needed early. The [Scheduler] exists before the thread,
//! [Scheduler::local] splits it on the thread, and [Uninit::init] starts it once we know how many
//! nodes there are.

mod consumer;
mod local;
mod producer;
#[cfg(test)]
mod tests;
mod treiber;

pub(crate) use consumer::{Consumer, Uninit};
pub(crate) use local::Local;
pub(crate) use producer::Producer;

use crate::poll::timer::Timers;
use crate::wake::Parker;
use treiber::TreiberStack;

use alloc::sync::Arc;

/// `Send`, not `Sync`: it owns the parker, which one thread parks on.
pub(crate) struct Scheduler {
    /// Makes the wakers for other threads. Local wakers push onto its stack.
    producer: Producer,
    /// Moves to the poll thread in [Self::local]; producers keep only its waker.
    parker: Parker,
}

impl Scheduler {
    pub(crate) fn new() -> Self {
        let parker = Parker::new();
        Self {
            producer: Producer {
                stack: Arc::new(TreiberStack::new()),
                unpark: parker.waker(),
            },
            parker,
        }
    }

    pub(crate) fn producer(&self) -> &Producer {
        &self.producer
    }

    /// Splits into what the poll thread runs, and what makes the contexts of its nodes.
    pub(crate) fn local(self) -> (Uninit, Local) {
        let timers = Timers::new();
        let uninit = Uninit::new(self.producer.stack.clone(), timers.clone(), self.parker);
        let local = Local {
            producer: self.producer,
            timers,
        };
        (uninit, local)
    }
}

#[cfg(test)]
impl Scheduler {
    /// A scheduler whose graph is ids `0..len`, past their first polls; its local half; a producer
    /// waking it; and whether its consumer is parked, readable from another thread.
    pub(crate) fn started(
        len: usize,
    ) -> (
        Consumer,
        Local,
        Producer,
        impl Fn() -> bool + Send + 'static,
    ) {
        let scheduler = Self::new();
        let producer = scheduler.producer.clone();
        let parked = scheduler.parker.parked_probe();
        let (uninit, local) = scheduler.local();
        let mut consumer = uninit.init(len);
        assert_eq!(consumer.woken(), (0..len).collect::<Vec<_>>());
        (consumer, local, producer, parked)
    }
}
