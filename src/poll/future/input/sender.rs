use super::shared::Shared;
use super::{Input, Receiver};
use crate::error::Error;
use crate::fatal;
use crate::node::routine::{Accept, TrySend};
use alloc::rc::Rc;

/// Where the node writes the input of its async fn.
pub struct Sender<T> {
    pub(super) shared: Rc<Shared<T>>,
}

impl<T> Sender<T> {
    /// Never waits. If the queue is full the item comes back, and the node is woken once there is
    /// room.
    pub fn try_send(&self, item: T) -> Result<Accept<T>, Error> {
        let awaking = {
            let mut inner = self.shared.borrow()?;
            if self
                .shared
                .bound
                .is_some_and(|bound| inner.buffer.len() >= bound.get())
            {
                inner.refused = true;
                return Ok(Accept::Full(item));
            }
            inner.buffer.push_back(Input::Data(item));
            inner.waiters.take()
        };
        awaking.wake(&self.shared.home);
        Ok(Accept::Accepted)
    }

    /// Always fits, also in a full queue, since a flush can't be refused.
    pub fn flush(&self) -> Result<(), Error> {
        let awaking = {
            let mut inner = self.shared.borrow()?;
            inner.buffer.push_back(Input::Flush);
            inner.waiters.take()
        };
        awaking.wake(&self.shared.home);
        Ok(())
    }

    /// Errors if the future returned without reading everything up to and including the flush. That
    /// is a bug in the future.
    pub fn ended(&self) -> Result<(), Error> {
        let inner = self.shared.borrow()?;
        if !inner.buffer.is_empty() {
            return Err(fatal!(
                "input queue still has items at segment end — future returned without draining input"
            ));
        }
        if !inner.closed {
            return Err(fatal!(
                "input queue not closed at segment end — future returned without receiving Flush"
            ));
        }
        Ok(())
    }

    pub fn receiver(&self) -> Receiver<T> {
        Receiver {
            shared: self.shared.clone(),
        }
    }

    /// Start over for the next future, if the last one [ended](Self::ended) well. A receiver kept
    /// from before stays closed, so it can't take the new future's data.
    pub fn renew(&mut self) -> Result<Receiver<T>, Error> {
        self.ended()?;
        // If no old receiver is left to see the reset we can reuse the queue and its buffer.
        match Rc::get_mut(&mut self.shared) {
            Some(shared) => shared.reset(),
            None => {
                let shared = &self.shared;
                self.shared = Rc::new(Shared::new(
                    shared.input.clone(),
                    shared.home.clone(),
                    shared.timers.clone(),
                    shared.bound,
                ));
            }
        }
        Ok(Receiver {
            shared: self.shared.clone(),
        })
    }
}

impl<T> TrySend<T> for Sender<T> {
    fn try_send(&mut self, message: T) -> Result<Accept<T>, Error> {
        Sender::try_send(self, message)
    }
}
