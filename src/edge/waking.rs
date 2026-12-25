//! An edge that wakes its consumer: [`sync`] plus one waker, cloned into every sender.

use crate::edge::sync;
use crate::error::Error;
use crate::graph::{
    self, BoxAs, Closeable, Get, Inlet, Outlet, Pushable, Receivable, Schedule, TryPush,
    TryPushable,
};
use crate::wake;
use core::num::NonZeroUsize;
use core::task::Waker;

/// Wakes the consumer when dropped; declared after the inner sender so the edge closes first.
struct WakeOnDrop(Waker);

impl Drop for WakeOnDrop {
    fn drop(&mut self) {
        self.0.wake_by_ref();
    }
}

/// The producing end. We wake the consumer whenever it has something new to see, be it a message or
/// that we are done.
pub struct Sender<MessageType> {
    inner: sync::Sender<MessageType>,
    waker: WakeOnDrop,
}

/// The consuming end. There can only be one, so it is neither `Clone` nor `Sync`. Closing it wakes
/// the producers, but not our own waker.
///
/// ```compile_fail,E0277
/// fn require_clone<T: Clone>() {}
/// require_clone::<areamy::edge::waking::Receiver<areamy::Message<usize>>>();
/// ```
///
/// ```compile_fail,E0277
/// fn require_sync<T: Sync>() {}
/// require_sync::<areamy::edge::waking::Receiver<areamy::Message<usize>>>();
/// ```
pub struct Receiver<MessageType> {
    inner: sync::Receiver<MessageType>,
    waker: Waker,
}

// The only place that asks for a `graph::Message`, since nobody gets a handle without going through
// here.
impl<MessageType: graph::Message + Send> Receiver<MessageType> {
    /// `bound` caps the buffer, signals included; `None` is unbounded.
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
    /// Blocks while a bounded edge is full. Wakes only after the message lands, so the woken
    /// consumer finds it.
    pub fn push_back(&self, message: MessageType) -> Result<(), Error> {
        self.inner.push_back(message)?;
        self.waker.0.wake_by_ref();
        Ok(())
    }

    /// This producer is done; the edge closes once every producer is. Idempotent.
    pub fn close(&mut self) -> Result<(), Error> {
        self.inner.close()?;
        self.waker.0.wake_by_ref();
        Ok(())
    }
}

/// Makes us a node, so that we can open a writer straight on the edge.
impl<MessageType> graph::Node for Receiver<MessageType> {}

impl<MessageType: graph::Message> Outlet for Sender<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Sender<MessageType> {
    fn try_push(&mut self, message: MessageType) -> Result<TryPush<MessageType>, Error> {
        let result = TryPushable::try_push(&mut self.inner, message)?;
        if matches!(result, TryPush::Pushed) {
            self.waker.0.wake_by_ref();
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
/// refused us has room again, or closes.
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
