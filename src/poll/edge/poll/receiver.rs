use super::Shared;
use crate::error::Error;
use crate::graph;
use crate::graph::{Inlet, Receivable};
use crate::{closed, fatal};
use alloc::rc::Rc;

/// Where we read from the edge. There is only one, and dropping it closes the edge.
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

    /// Close the edge. A producer waiting for room is woken to find it closed, any other finds out
    /// when it next pushes.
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

impl<MessageType: graph::Message> Inlet for Receiver<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> Receivable for Receiver<MessageType> {
    /// Take the oldest message, if there is one. If the producer was refused since the last one we
    /// took, this wakes it.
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
                // Only wake after releasing the buffer, since the waker may push.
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
