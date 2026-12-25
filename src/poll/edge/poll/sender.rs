use super::Shared;
use crate::error::Error;
use crate::graph;
use crate::graph::{Closeable, Outlet, Schedule, TryPush, TryPushable};
use crate::wake;
use crate::{closed, fatal};
use alloc::rc::Rc;

/// Where we push into the edge. There is only one, and dropping it closes the edge.
///
/// Don't share it through an `Rc<RefCell<_>>`. A bounded edge remembers one refusal and one waker,
/// so two producers would lose each other's wakes.
///
/// After a refusal the scheduled waker is woken at the next pop, or when the receiver closes.
///
/// ```compile_fail,E0277
/// fn require_send<T: Send>() {}
/// require_send::<areamy::poll::edge::Sender<areamy::Message<usize, areamy::Trackable<&'static str>>>>();
/// ```
pub struct Sender<MessageType> {
    shared: Rc<Shared<MessageType>>,
}

impl<MessageType> Sender<MessageType> {
    pub(super) fn new(shared: Rc<Shared<MessageType>>) -> Self {
        Self { shared }
    }

    fn close_and_wake(&self) {
        if !self.shared.closed.replace(true) {
            self.shared.consumer.wake();
        }
    }
}

impl<MessageType> Drop for Sender<MessageType> {
    fn drop(&mut self) {
        self.close_and_wake();
    }
}

impl<MessageType: graph::Message> Outlet for Sender<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Sender<MessageType> {
    /// Push without waiting. If the edge is full you get the message back. The first refusal since
    /// the last pop is [`TryPush::Full`] and the ones after it are [`TryPush::Stuck`]. A closed
    /// edge is `Closed`, also when it is full.
    fn try_push(&mut self, message: MessageType) -> Result<TryPush<MessageType>, Error> {
        if self.shared.closed.get() {
            return Err(closed!());
        }
        {
            let mut buffer = self
                .shared
                .buffer
                .try_borrow_mut()
                .map_err(|e| fatal!("{e}"))?;
            if self.shared.is_full(&buffer) {
                if self.shared.refused.replace(true) {
                    return Ok(TryPush::Stuck(message));
                }
                return Ok(TryPush::Full(message));
            }
            buffer.push_back(message);
        }
        // Only wake after releasing the buffer, since the waker may use the edge.
        self.shared.consumer.wake();
        Ok(TryPush::Pushed)
    }
}

impl<MessageType> Closeable for Sender<MessageType> {
    fn close(&mut self) -> Result<(), Error> {
        self.close_and_wake();
        Ok(())
    }
}

/// We only keep the local waker, since the edge never leaves its thread. Scheduling again replaces
/// it.
impl<MessageType> Schedule for Sender<MessageType> {
    fn schedule(&mut self, waker: wake::Waker) {
        self.shared.producer.set(Some(waker.local));
    }
}
