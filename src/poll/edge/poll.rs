//! An edge between two nodes on the same [poll thread](crate::poll::Thread), with one producer and
//! one consumer.
//!
//! A push wakes the consumer. If the edge has refused a message, the next pop wakes the producer.
//! Dropping either side closes the edge. That also wakes the consumer, and the producer if it waits
//! for room.

mod receiver;
mod sender;

pub use receiver::Receiver;
pub use sender::Sender;

use crate::wake::LocalWaker;
use alloc::collections::VecDeque;
use alloc::rc::Rc;
use core::cell::{Cell, RefCell};
use core::num::NonZeroUsize;

/// What the two sides share. Only the buffer is a `RefCell`, and we always release its borrow
/// before we wake anyone, since the waker may use the edge.
struct Shared<MessageType> {
    buffer: RefCell<VecDeque<MessageType>>,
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

    /// Wake the producer if it has scheduled a waker, which stays for the next time. We put it back
    /// before we wake it, since the wake may schedule a new one and that must not be overwritten.
    fn wake_producer(&self) {
        let producer = self.producer.take();
        let waker = producer.clone();
        self.producer.set(producer);
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

/// A new edge. Every push wakes `consumer`. The `bound` counts signals too, not only data.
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
