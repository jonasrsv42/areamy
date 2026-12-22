use crate::error::Error;
use crate::graph::{TryPush, TryPushable};

impl<PushableType: TryPushable + ?Sized> TryPushable for Box<PushableType> {
    fn try_push(&mut self, object: Self::Message) -> Result<TryPush<Self::Message>, Error> {
        PushableType::try_push(self.as_mut(), object)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::Trackable;
    use crate::graph::tests::Bounded;
    use crate::message::Message;
    use crate::work::Sink;

    /// Pushes 1 then 2 into a bound-1 sink: the second comes back.
    fn fills_at_one(
        pushable: &mut impl TryPushable<Message = Message<usize, Trackable<&'static str>>>,
    ) {
        assert_eq!(
            pushable.try_push(Message::Data(1)).unwrap(),
            TryPush::Pushed
        );
        assert_eq!(
            pushable.try_push(Message::Data(2)).unwrap(),
            TryPush::Full(Message::Data(2))
        );
    }

    #[test]
    fn try_push_forwards_through_box_dyn() {
        let mut pushable: Box<dyn Sink<Message = Message<usize, Trackable<&'static str>>>> =
            Box::new(Bounded::new(1));
        fills_at_one(&mut pushable);
    }
}
