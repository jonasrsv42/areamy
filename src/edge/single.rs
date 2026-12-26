use crate::edge::rotate::{Rotate, Rotation};
use crate::error::Error;
use crate::fatal;
use crate::graph::{Closeable, Outlet, Schedule, TryPushable};
use crate::wake;

/// An output with exactly one edge. Nothing is cloned, so the data doesn't need to be `Clone`.
pub struct Single<OutletType: Outlet> {
    edge: OutletType,
    /// The message that the edge refused, for [Rotate::retry] to try again.
    held: Option<OutletType::Message>,
}

impl<OutletType: Outlet> From<OutletType> for Single<OutletType> {
    fn from(edge: OutletType) -> Self {
        Single { edge, held: None }
    }
}

impl<OutletType: Outlet> Outlet for Single<OutletType> {
    type Message = OutletType::Message;
}

impl<OutletType: Outlet + Schedule> Schedule for Single<OutletType> {
    fn schedule(&mut self, waker: wake::Waker) {
        self.edge.schedule(waker);
    }
}

/// Closing drops a message that is still held.
impl<OutletType: Outlet + Closeable> Closeable for Single<OutletType> {
    fn close(&mut self) -> Result<(), Error> {
        self.held = None;
        self.edge.close()
    }
}

impl<OutletType: TryPushable + Schedule + Closeable> Single<OutletType> {
    fn deliver(&mut self, message: OutletType::Message) -> Result<Rotation, Error> {
        match self.edge.try_push(message)?.refused() {
            None => Ok(Rotation::Complete),
            Some(refused) => {
                self.held = Some(refused);
                Ok(Rotation::Suspended(0))
            }
        }
    }
}

impl<OutletType: TryPushable + Schedule + Closeable> Rotate for Single<OutletType> {
    fn suspended(&self) -> Option<usize> {
        self.held.as_ref().map(|_| 0)
    }

    fn retry(&mut self) -> Result<Rotation, Error> {
        match self.held.take() {
            None => Ok(Rotation::Complete),
            Some(message) => self.deliver(message),
        }
    }

    fn rotate(&mut self, message: OutletType::Message) -> Result<Rotation, Error> {
        // Pushing now would overtake the held message.
        if self.held.is_some() {
            return Err(fatal!("output pushed past a held message"));
        }
        self.deliver(message)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::sync::{Receiver, Sender};
    use crate::message::Message;
    use crate::wake::mock::counting_waker;
    use core::num::NonZeroUsize;
    use core::sync::atomic::Ordering;

    /// Not `Clone`: a [Single] must never need one.
    #[derive(Debug, PartialEq)]
    struct Owned(usize);

    fn single(bound: usize) -> (Single<Sender<Message<Owned>>>, Receiver<Message<Owned>>) {
        let receiver = Receiver::bounded(NonZeroUsize::new(bound).unwrap());
        (Single::from(receiver.sender()), receiver)
    }

    #[test]
    fn rotate_delivers_by_move() {
        let (mut single, receiver) = single(1);
        assert_eq!(
            single.rotate(Message::Data(Owned(1))).unwrap(),
            Rotation::Complete
        );
        assert_eq!(single.suspended(), None);
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(1))));
    }

    #[test]
    fn a_refusal_holds_until_retry_delivers() {
        let (mut single, receiver) = single(1);
        assert_eq!(
            single.rotate(Message::Data(Owned(1))).unwrap(),
            Rotation::Complete
        );
        assert_eq!(
            single.rotate(Message::Data(Owned(2))).unwrap(),
            Rotation::Suspended(0)
        );
        assert_eq!(single.suspended(), Some(0));
        // Still full: refused again, still held.
        assert_eq!(single.retry().unwrap(), Rotation::Suspended(0));
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(1))));
        assert_eq!(single.retry().unwrap(), Rotation::Complete);
        assert_eq!(single.suspended(), None);
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(2))));
        // Nothing held: retry has nothing to do.
        assert_eq!(single.retry().unwrap(), Rotation::Complete);
    }

    #[test]
    fn rotate_while_held_errors_and_keeps_the_held_message() {
        let (mut single, receiver) = single(1);
        let _ = single.rotate(Message::Data(Owned(1))).unwrap();
        let _ = single.rotate(Message::Data(Owned(2))).unwrap();
        assert!(single.rotate(Message::Data(Owned(3))).is_err());
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(1))));
        assert_eq!(single.retry().unwrap(), Rotation::Complete);
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(2))));
    }

    #[test]
    fn close_drops_the_held_message_and_closes_the_edge() {
        let (mut single, receiver) = single(1);
        let _ = single.rotate(Message::Data(Owned(1))).unwrap();
        let _ = single.rotate(Message::Data(Owned(2))).unwrap();
        single.close().unwrap();
        assert_eq!(single.suspended(), None);
        assert_eq!(receiver.poll().unwrap(), Some(Message::Data(Owned(1))));
        assert!(receiver.poll().unwrap_err().is_closed());
    }

    #[test]
    fn a_closed_edge_errors_without_holding() {
        let (mut single, receiver) = single(1);
        let _ = single.rotate(Message::Data(Owned(1))).unwrap();
        let _ = single.rotate(Message::Data(Owned(2))).unwrap();
        drop(receiver);
        // First the held message, then a new one.
        assert!(single.retry().unwrap_err().is_closed());
        assert_eq!(single.suspended(), None);
        let error = single.rotate(Message::Data(Owned(3))).unwrap_err();
        assert!(error.is_closed());
        assert_eq!(single.suspended(), None);
    }

    #[test]
    fn schedule_binds_the_edge() {
        let (mut single, receiver) = single(1);
        let (waker, wakes) = counting_waker();
        single.schedule(waker);
        let _ = single.rotate(Message::Data(Owned(1))).unwrap();
        let _ = single.rotate(Message::Data(Owned(2))).unwrap();
        // The refusal owes the bound waker a wake at the next pop.
        let _ = receiver.poll().unwrap();
        assert_eq!(wakes.load(Ordering::SeqCst), 1);
    }
}
