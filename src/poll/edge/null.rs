use crate::error::Error;
use crate::graph::{self, Closeable, Outlet, Schedule, TryPush, TryPushable};
use crate::wake;
use core::marker::PhantomData;

/// The `/dev/null` of sinks. It takes everything and keeps nothing.
pub struct Null<MessageType>(PhantomData<fn() -> MessageType>);

impl<MessageType: graph::Message> Null<MessageType> {
    pub fn new() -> Self {
        Self(PhantomData)
    }
}

impl<MessageType: graph::Message> Default for Null<MessageType> {
    fn default() -> Self {
        Self::new()
    }
}

impl<MessageType: graph::Message> Outlet for Null<MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Null<MessageType> {
    fn try_push(&mut self, _msg: MessageType) -> Result<TryPush<MessageType>, Error> {
        Ok(TryPush::Pushed)
    }
}

/// Nothing is ever refused, so there is never a reason to wake anyone.
impl<MessageType> Schedule for Null<MessageType> {
    fn schedule(&mut self, _waker: wake::Waker) {}
}

impl<MessageType> Closeable for Null<MessageType> {
    fn close(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_takes_everything_and_closes_without_an_error() {
        let mut null = Null::<crate::Message<usize>>::new();
        for value in 0..3 {
            let pushed = null.try_push(crate::Message::Data(value)).unwrap();
            assert_eq!(pushed, TryPush::Pushed);
        }
        null.close().unwrap();
    }
}
