//! Makes each node's [Context] while the graph is built. Stays on the poll thread.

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

    /// As [Self::context], with the waker already handed out when the node was reserved.
    pub(crate) fn context_with(&self, id: NodeId, sync: task::Waker) -> Context {
        Context {
            wake: wake::Waker {
                sync,
                local: LocalWaker::new(Waker {
                    id,
                    stack: self.producer.stack.clone(),
                }),
            },
            timer: Timer::new(id, &self.timers),
        }
    }
}

/// A node's same-thread waker.
struct Waker {
    id: NodeId,
    stack: Arc<TreiberStack>,
}

impl LocalWake for Waker {
    #[inline]
    fn wake(&self) {
        // No parker wake: the consumer runs on this thread.
        self.stack.push(self.id);
    }
}
