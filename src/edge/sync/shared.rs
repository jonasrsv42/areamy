//! What the senders and the receiver of an edge share, behind one lock.

use alloc::collections::VecDeque;
use core::mem;
use core::num::NonZeroUsize;
use core::sync::atomic::AtomicUsize;
use core::task::Waker;
use std::sync::{Condvar, Mutex, MutexGuard};

/// How much room a pop made, which decides how many blocked producers to wake.
pub(super) enum Freed {
    One,
    All,
}

/// What we can expect from an edge right now.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum State {
    /// There is something to read.
    Ready,
    /// Empty, but it is open and has a producer, so data may still arrive.
    Idle,
    /// Empty, and nothing can ever arrive since it is closed or has no producer.
    Exhausted,
}

pub(super) struct Inner<MessageType> {
    pub(super) buffer: VecDeque<MessageType>,
    pub(super) closed: bool,
    /// The receiver sleeps, so a push has to wake it.
    pub(super) consumer_waiting: bool,
    pub(super) bound: Option<NonZeroUsize>,
    /// How many producers sleep, so that a pop knows if there is anyone to wake.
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
    /// The receiver sleeps here until a message arrives or the edge closes.
    pub(super) not_empty: Condvar,
    /// Producers sleep here while the edge is full, until a pop makes room or the edge closes.
    pub(super) not_full: Condvar,
    pub(super) producer_count: AtomicUsize,
}

/// Close the edge even if an earlier panic has poisoned the lock. This is for when we are dropped,
/// since then we can't panic but still have to wake a receiver that waits.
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
    // Set it under the lock and before notifying, since everyone we wake checks `closed` again once
    // they have the lock.
    inner.closed = true;
    shared.not_empty.notify_all();
    // Blocked producers have to see the close and return `Closed`.
    shared.not_full.notify_all();
    // Refused senders too, their retry finds the edge closed.
    let refused = mem::take(&mut inner.refused);
    drop(inner);
    wake_all(refused);
}

/// A waker can run any code and may push into this very edge, so only wake after unlocking.
///
/// For the same reason cloning a waker must not touch the edge, since a `Full` clones one under the
/// lock. And a waker must not panic, otherwise the ones after it are never woken.
pub(super) fn wake_all(wakers: impl IntoIterator<Item = Waker>) {
    for waker in wakers {
        waker.wake();
    }
}
