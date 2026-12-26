//! A [`sync`] edge that also wakes its consumer. Every sender has a clone of the waker.

use crate::edge::sync;
use crate::error::Error;
use crate::graph::{
    self, BoxAs, Closeable, Get, Inlet, Outlet, Pushable, Receivable, Schedule, TryPush,
    TryPushable,
};
use crate::wake;
use core::num::NonZeroUsize;
use core::task::Waker;

/// Wakes the consumer when a sender is dropped. In [Sender] it comes after the inner sender, so if
/// that was the last one the edge has already closed when the consumer looks.
struct WakeOnDrop(Waker);

impl WakeOnDrop {
    fn wake(&self) {
        self.0.wake_by_ref();
    }
}

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.wake();
    }
}

/// Where we push into the edge. The consumer is woken whenever it has something new to see, be it a
/// message or that a producer is done.
pub struct Sender<MessageType> {
    inner: sync::Sender<MessageType>,
    waker: WakeOnDrop,
}

/// Where we read from the edge. There can only be one reader, so it is neither `Clone` nor `Sync`.
/// Closing it wakes the producers, but not the consumer.
pub struct Receiver<MessageType> {
    inner: sync::Receiver<MessageType>,
    waker: Waker,
}

// The only place that asks for a `graph::Message`, since nobody gets a handle without going through
// here.
impl<MessageType: graph::Message + Send> Receiver<MessageType> {
    pub(crate) fn new(waker: Waker, bound: Option<NonZeroUsize>) -> Self {
        let inner = match bound {
            Some(bound) => sync::Receiver::bounded(bound),
            None => sync::Receiver::new(),
        };
        Self { inner, waker }
    }
}

impl<MessageType> Receiver<MessageType> {
    pub fn sender(&self) -> Sender<MessageType> {
        Sender {
            inner: self.inner.sender(),
            waker: WakeOnDrop(self.waker.clone()),
        }
    }

    /// Take the oldest message, if there is one. `Closed` once no more can arrive, also when nobody
    /// ever connected.
    pub fn poll(&self) -> Result<Option<MessageType>, Error> {
        self.inner.try_pop()
    }

    pub fn close(&self) -> Result<(), Error> {
        self.inner.close()
    }

    pub(crate) fn state(&self) -> Result<sync::State, Error> {
        self.inner.state()
    }
}

impl<MessageType> Sender<MessageType> {
    /// Push `message`, waiting for room if the edge is full. We wake the consumer after the message
    /// is in, so that it finds it.
    pub fn push_back(&self, message: MessageType) -> Result<(), Error> {
        self.inner.push_back(message)?;
        self.waker.wake();
        Ok(())
    }

    /// We are done pushing. The edge closes once every producer is, and what we pushed can still be
    /// read. Closing twice is fine.
    pub fn close(&mut self) -> Result<(), Error> {
        self.inner.close()?;
        self.waker.wake();
        Ok(())
    }
}

/// An edge is also a node, so that we can open a writer straight on it.
impl<MessageType> graph::Node for Receiver<MessageType> {}

impl<MessageType: graph::Message> Outlet for Sender<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Sender<MessageType> {
    fn try_push(&mut self, message: MessageType) -> Result<TryPush<MessageType>, Error> {
        let result = TryPushable::try_push(&mut self.inner, message)?;
        if matches!(result, TryPush::Pushed) {
            self.waker.wake();
        }
        Ok(result)
    }
}

impl<MessageType: graph::Message> Pushable for Sender<MessageType> {
    fn push(&mut self, message: MessageType) -> Result<(), Error> {
        self.push_back(message)
    }
}

impl<MessageType> Closeable for Sender<MessageType> {
    fn close(&mut self) -> Result<(), Error> {
        Sender::close(self)
    }
}

/// This is the waker of the producer and not of the consumer. It is woken when a full edge that
/// refused a message has room again, or closes.
impl<MessageType> Schedule for Sender<MessageType> {
    fn schedule(&mut self, waker: wake::Waker) {
        Schedule::schedule(&mut self.inner, waker);
    }
}

impl<MessageType: graph::Message> Inlet for Receiver<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> Receivable for Receiver<MessageType> {
    fn try_recv(&mut self) -> Result<Option<MessageType>, Error> {
        self.poll()
    }
}

impl<ConnectionType, MessageType> Get<ConnectionType> for Receiver<MessageType>
where
    ConnectionType: ?Sized,
    Sender<MessageType>: BoxAs<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Ok(self.sender().box_as())
    }
}

#[cfg(test)]
mod tests;
