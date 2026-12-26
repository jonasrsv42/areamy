use super::Sender;
use super::shared::Shared;
use crate::error::Error;
use crate::node::routine::Next;
use alloc::rc::Rc;

/// Where the node reads the output of its async fn.
pub struct Receiver<T> {
    pub(super) shared: Rc<Shared<T>>,
}

impl<T> Receiver<T> {
    /// The next item. Taking one makes room, so we wake everyone who waits to send, once the borrow
    /// is released. If there is none the next send wakes the node.
    pub fn pop(&self) -> Result<Option<T>, Error> {
        let (item, awaking) = {
            let mut inner = self.shared.borrow()?;
            let Some(item) = inner.buffer.pop_front() else {
                inner.armed = true;
                return Ok(None);
            };
            (item, inner.waiters.take())
        };
        awaking.wake(&self.shared.home);
        Ok(Some(item))
    }

    pub fn sender(&self) -> Sender<T> {
        Sender {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Next<T> for Receiver<T> {
    fn next(&mut self) -> Result<Option<T>, Error> {
        self.pop()
    }
}
