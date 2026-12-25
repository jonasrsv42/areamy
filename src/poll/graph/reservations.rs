use super::{Graph, Reserved};
use crate::poll::scheduler::Scheduler;
use crate::thread::ThreadId;

use alloc::vec::Vec;
use core::marker::PhantomData;

/// Hands out nodes before their thread runs, so that other threads can already get their wakers.
pub(crate) struct Reservations<ThreadIdType: ThreadId> {
    scheduler: Scheduler,
    /// How many nodes are reserved. The next one gets this as its id.
    len: usize,
    _thread: PhantomData<fn() -> ThreadIdType>,
}

impl<ThreadIdType: ThreadId> Reservations<ThreadIdType> {
    pub(crate) fn new() -> Self {
        Self {
            scheduler: Scheduler::new(),
            len: 0,
            _thread: PhantomData,
        }
    }

    pub(crate) fn reserve(&mut self) -> Reserved<ThreadIdType> {
        let id = self.len;
        self.len += 1;
        Reserved::new(id, self.scheduler.producer().waker(id))
    }

    /// Start building, with a place kept for every reserved node. Call it on the poll thread, since
    /// the graph can't move to another one.
    pub(crate) fn local<'params>(self) -> Graph<'params, ThreadIdType> {
        let (uninit, local) = self.scheduler.local();
        let mut nodes = Vec::new();
        nodes.resize_with(self.len, || None);
        Graph {
            local,
            uninit,
            nodes,
        }
    }
}
