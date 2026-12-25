use super::Sender;
use super::shared::Shared;
use crate::error::Error;
use crate::node::routine::Next;
use alloc::rc::Rc;

/// Pops from the queue. Held by the node.
pub struct Receiver<T>(pub(super) Rc<Shared<T>>);

impl<T> Receiver<T> {
    /// Next item; a pop that frees room wakes every waiting send, after the borrow.
    pub fn pop(&self) -> Result<Option<T>, Error> {
        let (item, awaking) = {
            let mut inner = self.0.borrow()?;
            let Some(item) = inner.buffer.pop_front() else {
                inner.armed = true;
                return Ok(None);
            };
            (item, inner.waiters.take())
        };
        awaking.wake(&self.0.home);
        Ok(Some(item))
    }

    /// A sender into the queue.
    pub fn sender(&self) -> Sender<T> {
        Sender(self.0.clone())
    }
}

impl<T> Next<T> for Receiver<T> {
    fn next(&mut self) -> Result<Option<T>, Error> {
        self.pop()
    }
}
