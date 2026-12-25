//! A same-thread async edge: one producer, one consumer, both on one [crate::poll::Thread].
//!
//! Optionally bounded. A push wakes the consumer; a pop after a refusal wakes the producer's
//! scheduled waker. Dropping either end closes the edge and wakes the other.

mod receiver;
mod sender;

pub use receiver::Receiver;
pub use sender::Sender;

use crate::wake::LocalWaker;
use alloc::collections::VecDeque;
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};
use core::num::NonZeroUsize;

/// The state both ends share. Only the buffer is a `RefCell`, never borrowed across a wake.
struct Shared<MessageType> {
    buffer: RefCell<VecDeque<MessageType>>,
    /// Maximum messages the buffer holds, signals included; `None` is unbounded.
    bound: Option<NonZeroUsize>,
    closed: Cell<bool>,
    /// The producer was told the edge is full since the last pop. So the next pop has to wake it,
    /// and trying again before that is `Stuck`.
    refused: Cell<bool>,
    consumer: LocalWaker,
    /// Whoever waits for room. We wake the one stored here at that time.
    producer: Cell<Option<LocalWaker>>,
}

impl<MessageType> Shared<MessageType> {
    fn is_full(&self, buffer: &VecDeque<MessageType>) -> bool {
        self.bound.is_some_and(|bound| buffer.len() >= bound.get())
    }

    /// Wake the producer, if scheduled, leaving it scheduled. Put back before waking, so a wake
    /// that re-schedules isn't overwritten.
    fn wake_producer(&self) {
        let producer = self.producer.take();
        let waker = producer.clone();
        self.producer.set(producer);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// A new edge. Every push wakes `consumer`.
pub(crate) fn channel<MessageType>(
    consumer: LocalWaker,
    bound: Option<NonZeroUsize>,
) -> (Sender<MessageType>, Receiver<MessageType>) {
    let shared = Rc::new(Shared {
        buffer: RefCell::new(VecDeque::new()),
        bound,
        closed: Cell::new(false),
        refused: Cell::new(false),
        consumer,
        producer: Cell::new(None),
    });
    (Sender::new(shared.clone()), Receiver::new(shared))
}

#[cfg(test)]
mod tests;
