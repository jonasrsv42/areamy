//! The consumer end of an edge.

use super::sender::Sender;
use super::shared::{Freed, Inner, Shared, State, close, close_infallible, wake_all};
use crate::error::Error;
use crate::graph::{self, BoxAs, Get, Inlet};
use crate::{closed, fatal};
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::cell::Cell;
use core::marker::PhantomData;
use core::mem;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::task::Waker;
use std::sync::{Condvar, Mutex, MutexGuard};

/// The consuming end of an edge. There can only be one, so it is neither `Clone` nor `Sync`.
/// Dropping it closes the edge.
///
/// ```compile_fail,E0277
/// fn require_clone<T: Clone>() {}
/// require_clone::<areamy::edge::sync::Receiver<areamy::Message<usize>>>();
/// ```
///
/// ```compile_fail,E0277
/// fn require_sync<T: Sync>() {}
/// require_sync::<areamy::edge::sync::Receiver<areamy::Message<usize>>>();
/// ```
pub struct Receiver<MessageType> {
    shared: Arc<Shared<MessageType>>,
    /// A spare list to swap with the refused one, so that we don't allocate each time. It is taken
    /// out while we wake, and if a waker reads from the edge again it just finds an empty one.
    scratch: Cell<Vec<Waker>>,
    // PhantomData<Cell<()>> is Send + !Sync — prevents concurrent reads
    // racing on the blocking dequeue.
    _single_consumer: PhantomData<Cell<()>>,
}

// The only place that asks for a `graph::Message`, since nobody gets a handle without going through
// here.
impl<MessageType: graph::Message + Send> Receiver<MessageType> {
    /// An edge without a limit and without senders, which you get from [`Receiver::sender`].
    ///
    /// Get one before a blocking read. Without senders nothing can ever arrive, so the read returns
    /// `Closed`.
    pub fn new() -> Self {
        Self::with_bound(None)
    }

    /// An edge that holds at most `bound` messages, signals included, so that a slow consumer slows
    /// down its producers instead of letting the queue grow.
    ///
    /// [`Sender::push_back`] blocks when it is full. That is forever if the same thread is the one
    /// that should read.
    pub fn bounded(bound: NonZeroUsize) -> Self {
        Self::with_bound(Some(bound))
    }

    fn with_bound(bound: Option<NonZeroUsize>) -> Self {
        let shared = Arc::new(Shared {
            inner: Mutex::new(Inner {
                buffer: VecDeque::new(),
                closed: false,
                consumer_waiting: false,
                bound,
                producers_waiting: 0,
                progress: 0,
                refused: Vec::new(),
            }),
            not_empty: Condvar::new(),
            not_full: Condvar::new(),
            producer_count: AtomicUsize::new(0),
        });
        Self {
            shared,
            scratch: Cell::new(Vec::new()),
            _single_consumer: PhantomData,
        }
    }
}

impl<MessageType: graph::Message + Send> Default for Receiver<MessageType> {
    fn default() -> Self {
        Self::new()
    }
}

impl<MessageType> Drop for Receiver<MessageType> {
    fn drop(&mut self) {
        close_infallible(&self.shared);
    }
}

impl<MessageType> Receiver<MessageType> {
    /// Another producer for this edge.
    pub fn sender(&self) -> Sender<MessageType> {
        self.shared.producer_count.fetch_add(1, Ordering::Relaxed);
        Sender {
            shared: self.shared.clone(),
            refused_at: None,
            waker: None,
            released: false,
        }
    }

    pub(crate) fn state(&self) -> Result<State, Error> {
        let inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        if !inner.buffer.is_empty() {
            return Ok(State::Ready);
        }
        if inner.closed || self.shared.producer_count.load(Ordering::Acquire) == 0 {
            return Ok(State::Exhausted);
        }
        Ok(State::Idle)
    }

    /// Block until the buffer is non-empty. `Closed` if nothing could
    /// ever wake us.
    fn wait_nonempty(&self) -> Result<MutexGuard<'_, Inner<MessageType>>, Error> {
        let mut inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        while inner.buffer.is_empty() {
            if inner.closed || self.shared.producer_count.load(Ordering::Acquire) == 0 {
                return Err(closed!());
            }
            // Set on every iteration: a spurious wakeup must re-arm it.
            inner.consumer_waiting = true;
            inner = self
                .shared
                .not_empty
                .wait(inner)
                .map_err(|e| fatal!("{e}"))?;
        }
        Ok(inner)
    }

    /// Take the oldest message, waiting for one if we have to. `Closed` once no more can arrive.
    pub fn read_front(&self) -> Result<MessageType, Error> {
        let mut inner = self.wait_nonempty()?;
        let Some(msg) = inner.buffer.pop_front() else {
            return fatal!("non-empty queue with no element").into();
        };
        self.drained(inner, Freed::One);
        Ok(msg)
    }

    /// Take everything there is, waiting if there is nothing. `Closed` once no more can arrive.
    pub fn read_all(&self) -> Result<Vec<MessageType>, Error> {
        let mut inner = self.wait_nonempty()?;
        let messages = inner.buffer.drain(..).collect();
        self.drained(inner, Freed::All);
        Ok(messages)
    }

    /// Non-blocking pop. `Ok(None)` when open and empty, `Err(Closed)`
    /// when closed and empty. Unlike the blocking reads this ignores
    /// the producer count, so an unconnected edge stays `Ok(None)`.
    pub fn poll(&self) -> Result<Option<MessageType>, Error> {
        let mut inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        match inner.buffer.pop_front() {
            Some(msg) => {
                self.drained(inner, Freed::One);
                Ok(Some(msg))
            }
            None if inner.closed => Err(closed!()),
            None => Ok(None),
        }
    }

    /// Like [Self::poll], except that an edge that never had a sender counts as `Closed`.
    pub(crate) fn try_pop(&self) -> Result<Option<MessageType>, Error> {
        let mut inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        match inner.buffer.pop_front() {
            Some(msg) => {
                self.drained(inner, Freed::One);
                Ok(Some(msg))
            }
            None if inner.closed || self.shared.producer_count.load(Ordering::Acquire) == 0 => {
                Err(closed!())
            }
            None => Ok(None),
        }
    }

    /// Every pop ends here. We bump `progress` and take the refused wakers under the same lock, so
    /// the list only has refusals from after the last pop. We wake after unlocking.
    ///
    /// One free slot wakes one blocked thread, as that thread is sure to use it. A waker only tells
    /// someone to try again and they may not, so we wake all of them. Otherwise the slot could go
    /// unused while the others sleep.
    fn drained(&self, mut inner: MutexGuard<'_, Inner<MessageType>>, freed: Freed) {
        inner.progress = inner.progress.wrapping_add(1);
        // Read under the lock: producers count themselves in under the same lock before waiting,
        // so a parked producer is never missed.
        let producers_waiting = inner.producers_waiting > 0;
        // Out of line, so the common pop (nobody refused) stays small enough to inline.
        if !inner.refused.is_empty() {
            return self.drained_refused(inner, producers_waiting, freed);
        }
        // Unlock before notifying, so woken producers don't immediately block on our lock.
        drop(inner);
        self.notify_producers(producers_waiting, freed);
    }

    /// The rest of [`Self::drained`] when someone was refused. We still have the lock.
    #[cold]
    #[inline(never)]
    fn drained_refused(
        &self,
        mut inner: MutexGuard<'_, Inner<MessageType>>,
        producers_waiting: bool,
        freed: Freed,
    ) {
        let mut refused = mem::replace(&mut inner.refused, self.scratch.take());
        // Unlock before waking, so woken producers don't immediately block on our lock.
        drop(inner);
        self.notify_producers(producers_waiting, freed);
        wake_all(refused.drain(..));
        self.scratch.set(refused);
    }

    fn notify_producers(&self, producers_waiting: bool, freed: Freed) {
        if producers_waiting {
            match freed {
                Freed::One => self.shared.not_full.notify_one(),
                Freed::All => self.shared.not_full.notify_all(),
            }
        }
    }

    /// Wait until there is something to read, without taking it. `Closed` once no more can arrive.
    pub fn wait_front(&self) -> Result<(), Error> {
        self.wait_nonempty().map(|_| ())
    }

    /// No more pushes from now on. What is already in the buffer can still be read.
    pub fn close(&self) -> Result<(), Error> {
        let inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        close(&self.shared, inner);
        Ok(())
    }

    pub fn len(&self) -> Result<usize, Error> {
        let inner = self.shared.inner.lock().map_err(|e| fatal!("{e}"))?;
        Ok(inner.buffer.len())
    }

    pub fn is_empty(&self) -> Result<bool, Error> {
        Ok(self.len()? == 0)
    }
}

/// Makes us a node, so that we can open a writer straight on the edge.
impl<MessageType> graph::Node for Receiver<MessageType> {}

impl<MessageType: graph::Message> Inlet for Receiver<MessageType> {
    type Message = MessageType;
}

// Receiver acts as a connection point in the graph: `Get::get(&receiver)`
// makes a fresh Sender so upstream nodes can push into it.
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
impl<MessageType> Receiver<MessageType> {
    /// Producers currently parked on a full edge; lets tests wait for a real block.
    pub(crate) fn producers_waiting(&self) -> usize {
        self.shared
            .inner
            .lock()
            .map(|inner| inner.producers_waiting)
            .unwrap_or(0)
    }
}
