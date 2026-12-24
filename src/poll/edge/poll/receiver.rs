//! The consumer end.

use super::Shared;
use crate::error::Error;
use crate::graph;
use crate::graph::marker::Connection;
use crate::graph::{Inlet, Receivable};
use crate::{closed, fatal};
use alloc::rc::Rc;

/// Consumer handle. `!Send`, `!Clone`: the edge's only consumer. Dropping it closes the edge.
///
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<areamy::poll::edge::Receiver<areamy::Message<usize, areamy::Trackable<&'static str>>>>();
/// ```
pub struct Receiver<MessageType> {
    shared: Rc<Shared<MessageType>>,
}

impl<MessageType> Receiver<MessageType> {
    pub(super) fn new(shared: Rc<Shared<MessageType>>) -> Self {
        Self { shared }
    }

    /// Mark the edge closed and wake a producer refused since the last pop: its retry finds the
    /// edge closed. Idempotent. A producer not refused since then learns of it only at its next
    /// push.
    pub fn close(&self) {
        self.shared.closed.set(true);
        if self.shared.refused.take() {
            self.shared.wake_producer();
        }
    }
}

impl<MessageType> Drop for Receiver<MessageType> {
    fn drop(&mut self) {
        self.close();
    }
}

impl<MessageType> Connection for Receiver<MessageType> {}

impl<MessageType: graph::Message> Inlet for Receiver<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> Receivable for Receiver<MessageType> {
    /// A pop after a refusal wakes the producer, once.
    fn try_recv(&mut self) -> Result<Option<MessageType>, Error> {
        let popped = {
            let mut buffer = self
                .shared
                .buffer
                .try_borrow_mut()
                .map_err(|e| fatal!("{e}"))?;
            buffer.pop_front()
        };
        match popped {
            Some(message) => {
                // Woken outside the borrow: the waker may push.
                if self.shared.refused.take() {
                    self.shared.wake_producer();
                }
                Ok(Some(message))
            }
            None if self.shared.closed.get() => Err(closed!()),
            None => Ok(None),
        }
    }
}
