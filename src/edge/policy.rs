//! Edges that decide which signals get through.

use crate::error::Error;
use crate::graph::{Closeable, Outlet, Pushable, Schedule, TryPush, TryPushable};
use crate::message::Message;
use crate::signal::Origin;
use crate::wake;

/// Lets a signal through only if it comes right after data.
///
/// Our graphs can have cycles, and this is what stops a signal from going around one forever. A
/// signal that comes back without new data in front of it has made an empty circuit and would just
/// repeat itself, so we drop it. If every lap gives new data then it does keep going though.
#[derive(Debug)]
pub struct FollowData<SinkType> {
    inner: SinkType,
    last_was_data: bool,
}

impl<SinkType> FollowData<SinkType> {
    pub fn new(inner: SinkType) -> Self {
        Self {
            inner,
            last_was_data: false,
        }
    }

    /// Not just a question, since it also remembers `message` for the next one.
    fn passes<DataType, SignalType: Origin>(
        &mut self,
        message: &Message<DataType, SignalType>,
    ) -> bool {
        let is_data = message.as_data().is_some();
        let passes = is_data || self.last_was_data;
        self.last_was_data = is_data;
        passes
    }
}

impl<SinkType, DataType, SignalType> Pushable for FollowData<SinkType>
where
    SinkType: Pushable<Message = Message<DataType, SignalType>>,
    SignalType: Origin,
{
    fn push(&mut self, message: Self::Message) -> Result<(), Error> {
        if self.passes(&message) {
            self.inner.push(message)?;
        }
        Ok(())
    }
}

impl<SinkType> Outlet for FollowData<SinkType>
where
    SinkType: Outlet,
{
    type Message = SinkType::Message;
}

impl<SinkType, DataType, SignalType> TryPushable for FollowData<SinkType>
where
    SinkType: TryPushable<Message = Message<DataType, SignalType>>,
    SignalType: Origin,
{
    /// A refused message will be pushed again, so it must not count as passed. Otherwise a refused
    /// Flush would be dropped on the retry, as a signal that follows a signal.
    fn try_push(&mut self, message: Self::Message) -> Result<TryPush<Self::Message>, Error> {
        let last_was_data = self.last_was_data;

        // A dropped signal is consumed, same as `push` returning Ok.
        if !self.passes(&message) {
            return Ok(TryPush::Pushed);
        }

        let result = self.inner.try_push(message)?;

        // Handed back, so forget that we saw it.
        if !matches!(result, TryPush::Pushed) {
            self.last_was_data = last_was_data;
        }

        Ok(result)
    }
}

impl<SinkType> Closeable for FollowData<SinkType>
where
    SinkType: Closeable,
{
    fn close(&mut self) -> Result<(), Error> {
        self.inner.close()
    }
}

impl<SinkType: Schedule> Schedule for FollowData<SinkType> {
    fn schedule(&mut self, waker: wake::Waker) {
        self.inner.schedule(waker);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Message;
    use crate::edge::sync::Receiver;
    use crate::graph::tests::Bounded;
    use crate::tests::support::{DEADLINE, deadline};
    use core::num::NonZeroUsize;

    #[test]
    fn try_push_hands_data_back_when_full_and_forgets_it() {
        let mut edge = FollowData::new(Bounded::new(0));
        assert_eq!(
            edge.try_push(Message::Data(1)).unwrap(),
            TryPush::Full(Message::Data(1))
        );
        edge.inner.bound = 1;

        // The data never got through, so this Flush doesn't follow any.
        assert_eq!(
            edge.try_push(Message::Flush("f".into())).unwrap(),
            TryPush::Pushed
        );
        assert!(edge.inner.items.is_empty());
    }

    #[test]
    fn try_push_full_signal_is_forwarded_on_retry() {
        let mut edge = FollowData::new(Bounded::new(1));
        assert_eq!(edge.try_push(Message::Data(1)).unwrap(), TryPush::Pushed);

        assert_eq!(
            edge.try_push(Message::Data(2)).unwrap(),
            TryPush::Full(Message::Data(2))
        );
        let TryPush::Full(flush) = edge.try_push(Message::Flush("f".into())).unwrap() else {
            panic!("expected Full");
        };
        edge.inner.items.clear();

        // The refused Flush still follows data, so the retry forwards it.
        assert_eq!(edge.try_push(flush).unwrap(), TryPush::Pushed);
        assert_eq!(edge.inner.items, vec![Message::Flush("f".into())]);
    }

    #[test]
    fn try_push_stuck_signal_is_forwarded_on_retry() {
        let rx = Receiver::<Message<f64>>::bounded(NonZeroUsize::MIN);
        let mut edge = FollowData::new(rx.sender());
        assert_eq!(edge.try_push(Message::Data(1.0)).unwrap(), TryPush::Pushed);

        let TryPush::Full(flush) = edge.try_push(Message::Flush("f".into())).unwrap() else {
            panic!("expected Full");
        };
        let TryPush::Stuck(flush) = edge.try_push(flush).unwrap() else {
            panic!("expected Stuck");
        };
        rx.read_front().unwrap();

        // Refused twice, still follows data, so the retry forwards it.
        assert_eq!(edge.try_push(flush).unwrap(), TryPush::Pushed);
        // `poll`, not `read_front`: a dropped Flush must fail here, not hang.
        assert_eq!(rx.poll().unwrap(), Some(Message::Flush("f".into())));
    }

    #[test]
    fn try_push_dropped_signal_counts_as_pushed() {
        let mut edge = FollowData::new(Bounded::new(1));
        assert_eq!(
            edge.try_push(Message::Flush("f".into())).unwrap(),
            TryPush::Pushed
        );
        assert!(edge.inner.items.is_empty());
    }

    #[test]
    fn a_signal_passes_only_right_behind_data() {
        let _deadline = deadline(DEADLINE);
        let edge = Receiver::<Message<f64>>::new();
        let mut follow = FollowData::new(edge.sender());

        // No data yet: dropped.
        follow.push(Message::Flush("1".into())).unwrap();
        follow.push(Message::Data(3.5)).unwrap();
        // Right behind data: passes.
        follow.push(Message::Marker("2".into())).unwrap();
        // Right behind a signal: dropped.
        follow.push(Message::Flush("3".into())).unwrap();
        follow.push(Message::Data(4.0)).unwrap();
        follow.push(Message::Flush("4".into())).unwrap();

        assert_eq!(
            edge.read_all().unwrap(),
            vec![
                Message::Data(3.5),
                Message::Marker("2".into()),
                Message::Data(4.0),
                Message::Flush("4".into()),
            ]
        );
    }
}
