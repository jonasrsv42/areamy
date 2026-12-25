//! The state both ends of an edge share, behind one lock.

use alloc::collections::VecDeque;
use core::mem;
use core::num::NonZeroUsize;
use core::sync::atomic::AtomicUsize;
use core::task::Waker;
use std::sync::{Condvar, Mutex, MutexGuard};

/// How many slots a pop freed, which decides how many blocked producers to wake.
pub(super) enum Freed {
    One,
    All,
}

/// What a waiter can do with an edge right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// Has buffered data.
    Ready,
    /// Empty, but open with a live producer so data may still arrive.
    Idle,
    /// Empty and nothing can ever arrive: closed, or no producer left.
    Exhausted,
}

pub(super) struct Inner<MessageType> {
    pub(super) buffer: VecDeque<MessageType>,
    pub(super) closed: bool,
    /// The receiver is parked on `not_empty`; pushes only notify it when set.
    pub(super) consumer_waiting: bool,
    /// Maximum messages the buffer holds, signals included; `None` is unbounded.
    pub(super) bound: Option<NonZeroUsize>,
    /// Producers parked on `not_full`; pops only notify it when non-zero.
    pub(super) producers_waiting: usize,
    /// Bumped each time the consumer takes something, be it one message or all of them. If a sender
    /// is refused twice at the same value then nothing has moved and it is
    /// [`TryPush::Stuck`](crate::graph::TryPush::Stuck). It wraps, so only compare for equality.
    pub(super) progress: u64,
    /// Wakers of the senders that were refused since the consumer last took something. Taking
    /// something, or a close, takes the whole list, and a sender adds its waker at most once in
    /// between. Only scheduling a new waker adds another entry, and then we wake the old one too.
    /// We don't look for duplicates.
    pub(super) refused: Vec<Waker>,
}

impl<MessageType> Inner<MessageType> {
    pub(super) fn is_full(&self) -> bool {
        self.bound
            .is_some_and(|bound| self.buffer.len() >= bound.get())
    }
}

pub(super) struct Shared<MessageType> {
    pub(super) inner: Mutex<Inner<MessageType>>,
    /// Wakes the receiver when a message arrives or the edge closes.
    pub(super) not_empty: Condvar,
    /// Wakes producers blocked on a full bounded edge when a pop frees room or the edge closes.
    pub(super) not_full: Condvar,
    pub(super) producer_count: AtomicUsize,
}

/// Close the edge, tolerating a poisoned mutex.
///
/// Drop paths cannot panic and must still wake a blocked receiver even
/// if a previous panic poisoned the inner mutex.
pub(super) fn close_infallible<MessageType>(shared: &Shared<MessageType>) {
    let inner = shared
        .inner
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    close(shared, inner);
}

/// Close the edge, release the lock and wake everyone who waits on it. Always close through here,
/// otherwise someone is left asleep.
pub(super) fn close<MessageType>(
    shared: &Shared<MessageType>,
    mut inner: MutexGuard<'_, Inner<MessageType>>,
) {
    // Set before notifying, under the lock: every woken waiter re-checks `closed` after
    // re-locking.
    inner.closed = true;
    shared.not_empty.notify_all();
    // Blocked producers must observe the close and return `Closed`.
    shared.not_full.notify_all();
    // Refused senders too: their retry finds the edge closed.
    let refused = mem::take(&mut inner.refused);
    drop(inner);
    wake_all(refused);
}

/// Wake each taken waker. Only after unlocking: a wake runs foreign code, which may retry (and
/// lock) the edge. Wakers must not panic (the rest of a taken batch would go unwoken), and must
/// not touch the edge when cloned (`Full` clones one under the edge lock).
pub(super) fn wake_all(wakers: impl IntoIterator<Item = Waker>) {
    for waker in wakers {
        waker.wake();
    }
}
