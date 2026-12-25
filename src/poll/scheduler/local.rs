//! Makes the [Context] of every node while the graph is built. It stays on the poll thread, since
//! the local wakers can't leave it.

use super::Producer;
use super::treiber::TreiberStack;
use crate::poll::Context;
use crate::poll::graph::NodeId;
use crate::poll::timer::{Timer, Timers};
use crate::wake::{self, LocalWake, LocalWaker};

use alloc::sync::Arc;
use core::task;

pub(crate) struct Local {
    pub(super) producer: Producer,
    pub(super) timers: Timers,
}

impl Local {
    pub(crate) fn context(&self, id: NodeId) -> Context {
        self.context_with(id, self.producer.waker(id))
    }

    /// The context of a node that was reserved earlier. `sync` is the waker we handed out then.
    pub(crate) fn context_with(&self, id: NodeId, sync: task::Waker) -> Context {
        let timer = Timer::new(id, sync.clone(), &self.timers);
        Context {
            wake: wake::Waker {
                sync,
                local: LocalWaker::new(Waker {
                    id,
                    stack: self.producer.stack.clone(),
                }),
            },
            timer,
        }
    }
}

/// Wakes a node from the thread that polls it.
struct Waker {
    id: NodeId,
    stack: Arc<TreiberStack>,
}

impl LocalWake for Waker {
    #[inline]
    fn wake(&self) {
        // The consumer runs on this thread, so it isn't asleep and we need not wake its parker.
        self.stack.push(self.id);
    }
}
