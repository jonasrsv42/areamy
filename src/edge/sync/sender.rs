use super::shared::{Inner, Shared, close_infallible};
use crate::error::Error;
use crate::graph::{self, BoxAs, Closeable, Get, Outlet, Pushable, Schedule, TryPush, TryPushable};
use crate::wake;
use crate::{closed, fatal};
use alloc::sync::Arc;
use core::mem;
use core::sync::atomic::Ordering;
use core::task::Waker;
use std::sync::MutexGuard;

/// Where we push into an edge. Every clone counts as another producer, and the edge closes when
/// all of them are closed or dropped.
///
/// Don't share a handle between two producers. It remembers when it was last refused, so one of
/// them could be told [`TryPush::Stuck`] because of the other.
///
/// After a [`TryPush::Full`] the waker from [`Schedule`] is woken by the next pop or close, and a
/// [`TryPush::Stuck`] in between relies on that same wake. A clone starts without a waker, and
/// without one a refusal wakes nobody.
pub struct Sender<MessageType> {
    pub(super) shared: Arc<Shared<MessageType>>,
    /// The edge's progress when this sender was last refused. A new waker resets it, since that
    /// refusal didn't record the new one. A successful push doesn't have to, since there was only
    /// room because progress moved on.
    pub(super) refused_at: Option<u64>,
    /// Whom to wake when there is room again. We only need the `sync` half of the [wake::Waker],
    /// since the edge crosses threads.
    pub(super) waker: Option<Waker>,
    /// This producer is done, so it no longer keeps the edge open.
    pub(super) released: bool,
}

/// Replaces the waker. If the old one is already recorded for a refusal it is still woken, once.
impl<MessageType> Schedule for Sender<MessageType> {
    fn schedule(&mut self, waker: wake::Waker) {
        // It is the same waker. If we were refused then it is already recorded, so keep the
        // refusal, otherwise the next one would record it twice.
        if self
            .waker
            .as_ref()
            .is_some_and(|current| current.will_wake(&waker.sync))
        {
            return;
        }
        self.waker = Some(waker.sync);
        // Any refusal so far recorded nothing for this waker. Forget it, so that the next one is
        // `Full` and records it. Otherwise we get `Stuck` and this waker is never woken.
        self.refused_at = None;
    }
}

impl<MessageType> Clone for Sender<MessageType> {
    fn clone(&self) -> Self {
        // If this producer is done then so is its clone, since it can't reopen the edge.
        if !self.released {
            // Relaxed is enough, same as in `Arc::clone`. There is nothing to synchronize here,
            // since the new sender can only be used through its new owner.
            self.shared.producer_count.fetch_add(1, Ordering::Relaxed);
        }
        // The clone is its own producer, so it starts without a refusal or a waker.
        Self {
            shared: self.shared.clone(),
            refused_at: None,
            waker: None,
            released: self.released,
        }
    }
}

impl<MessageType> Drop for Sender<MessageType> {
    fn drop(&mut self) {
        if self.release() {
            close_infallible(&self.shared);
        }
    }
}

impl<MessageType> Sender<MessageType> {
    /// Stop counting as a producer, which only happens once. True if this was the last one, and
    /// then the caller has to close the edge.
    fn release(&mut self) -> bool {
        !mem::replace(&mut self.released, true)
            && self.shared.producer_count.fetch_sub(1, Ordering::AcqRel) == 1
    }

    /// Push `message`, waiting for room if the edge is full. `Closed` if the edge is closed, or if
    /// this sender is.
    pub fn push_back(&self, message: MessageType) -> Result<(), Error> {
        if self.released {
            return Err(closed!());
        }
        let mut inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        if inner.is_full() && !inner.closed {
            inner = self.wait_for_room(inner)?;
        }
        // Also checked after the wait, since a close wakes producers that wait for room.
        if inner.closed {
            return Err(closed!());
        }
        inner.buffer.push_back(message);
        self.wake_consumer(inner);
        Ok(())
    }

    /// Sleep until the edge has room or closes. The count tells pops to notify, and `wait_while`
    /// takes care of spurious wakeups.
    fn wait_for_room<'a>(
        &'a self,
        mut inner: MutexGuard<'a, Inner<MessageType>>,
    ) -> Result<MutexGuard<'a, Inner<MessageType>>, Error> {
        // Count in before the wait lets go of the lock. A pop reads the count under the same lock,
        // so it can't miss us.
        inner.producers_waiting += 1;
        let waited = self
            .shared
            .not_full
            .wait_while(inner, |inner| inner.is_full() && !inner.closed);
        // We get the guard back even if the lock is poisoned, so the count is always restored.
        let (mut inner, poisoned) = match waited {
            Ok(inner) => (inner, false),
            Err(poison) => (poison.into_inner(), true),
        };
        inner.producers_waiting -= 1;
        if poisoned {
            return Err(fatal!("edge lock poisoned"));
        }
        Ok(inner)
    }

    /// Push without waiting. If the edge is full we get the message back, as [`TryPush::Stuck`] if
    /// nothing was taken since this sender was last refused and otherwise as [`TryPush::Full`]. If
    /// the edge is closed we get `Closed`, even when it is also full.
    pub fn try_push_back(&mut self, message: MessageType) -> Result<TryPush<MessageType>, Error> {
        if self.released {
            return Err(closed!());
        }
        let mut inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        if inner.closed {
            return Err(closed!());
        }
        if inner.is_full() {
            // No progress since our last refusal, so a retry would spin. Our waker, if we have one,
            // is already in the list, and recording it again would duplicate it.
            if self.refused_at == Some(inner.progress) {
                return Ok(TryPush::Stuck(message));
            }
            self.refused_at = Some(inner.progress);
            // Recorded under the same lock that saw the edge full, so any later pop or close takes
            // it.
            if let Some(waker) = &self.waker {
                inner.refused.push(waker.clone());
            }
            return Ok(TryPush::Full(message));
        }
        inner.buffer.push_back(message);
        self.wake_consumer(inner);
        Ok(TryPush::Pushed)
    }

    /// Wake the receiver, if it waits. There is at most one, since [`Receiver`](super::Receiver) is
    /// `!Sync`.
    fn wake_consumer(&self, mut inner: MutexGuard<'_, Inner<MessageType>>) {
        // Read and clear it under the lock, since the receiver sets it under the same lock before
        // it waits.
        let consumer_waiting = mem::take(&mut inner.consumer_waiting);
        // Unlock before notifying, so the woken receiver doesn't immediately block on our lock.
        drop(inner);
        if consumer_waiting {
            self.shared.not_empty.notify_one();
        }
    }

    /// We are done pushing. The edge closes once every producer is, and what we pushed can still be
    /// read. Closing twice is fine.
    pub fn close(&mut self) -> Result<(), Error> {
        // Can't fail, same as `Drop`. Once we have stopped counting nobody else will close the
        // edge, so we have to do it even if the lock is poisoned.
        if self.release() {
            close_infallible(&self.shared);
        }
        Ok(())
    }
}

/// A sender is also a node, so that we can open another writer on the same edge.
impl<MessageType> graph::Node for Sender<MessageType> {}

impl<MessageType: graph::Message> Outlet for Sender<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Sender<MessageType> {
    fn try_push(&mut self, message: MessageType) -> Result<TryPush<MessageType>, Error> {
        self.try_push_back(message)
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

impl<ConnectionType, MessageType> Get<ConnectionType> for Sender<MessageType>
where
    ConnectionType: ?Sized,
    Sender<MessageType>: BoxAs<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Ok(self.clone().box_as())
    }
}
