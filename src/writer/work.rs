use crate::edge::deadlock::deadlock;
use crate::error::Error;
use crate::graph::{self, Closeable, Get, Outlet, Pushable, TryPush, TryPushable, Unary};
use crate::message::Message;
use crate::work::DynSink;

mod expects;
pub use expects::Expects;

/// A [`Writer`] is a convenience type for pushing into the input of a node from outside of the
/// graph.
pub struct Writer<'params, MessageType> {
    inner: Box<DynSink<'params, MessageType>>,
}

impl<'params, MessageType> Writer<'params, MessageType> {
    /// Like [Writes::writer], but for any signal type and not just [Trackable](crate::Trackable).
    pub fn of(node: &impl Get<DynSink<'params, MessageType>, Unary>) -> Result<Self, Error> {
        let inner = node.get()?;
        Ok(Self { inner })
    }
}

/// [`Writes`] lets us open a [Writer] into a node.
///
/// ```ignore
/// let mut input = encoder.writer()?;
/// let mut left = mixer.at_ref(Left).writer()?;
/// ```
pub trait Writes: Sized {
    fn writer<'params, DataType>(&self) -> Result<Writer<'params, Message<DataType>>, Error>
    where
        Self: Get<DynSink<'params, Message<DataType>>, Unary>,
    {
        Writer::of(self)
    }
}

impl<NodeType: graph::Node> Writes for NodeType {}

impl<MessageType: graph::Message> Outlet for Writer<'_, MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Writer<'_, MessageType> {
    fn try_push(&mut self, object: Self::Message) -> Result<TryPush<Self::Message>, Error> {
        self.inner.try_push(object)
    }
}

impl<MessageType: graph::Message> Pushable for Writer<'_, MessageType> {
    /// Blocks while the input is full. That is forever if we are also the thread that should drain
    /// it. The `trace` feature logs when we block.
    fn push(&mut self, object: Self::Message) -> Result<(), Error> {
        match self.inner.try_push(object)? {
            TryPush::Pushed => Ok(()),
            // We have nothing else to run in the meantime, so we just block, and log it.
            TryPush::Full(object) | TryPush::Stuck(object) => {
                deadlock("Writer", 0, || self.inner.push(object))
            }
        }
    }
}

impl<MessageType: graph::Message> Closeable for Writer<'_, MessageType> {
    fn close(&mut self) -> Result<(), Error> {
        self.inner.close()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::edge::sync::Receiver;
    use crate::edge::sync::tests::{join_within, wait_until};
    use core::num::NonZeroUsize;
    use std::thread;

    struct MockNode {
        input: Receiver<Message<usize>>,
    }

    impl graph::Node for MockNode {}

    impl Get<DynSink<'static, Message<usize>>> for MockNode {
        fn get(&self) -> Result<Box<DynSink<'static, Message<usize>>>, Error> {
            Get::get(&self.input)
        }
    }

    /// The node gets everything we pushed, and only then the close.
    #[test]
    fn a_close_goes_behind_what_was_pushed() {
        let mock_node = MockNode {
            input: Receiver::new(),
        };
        let messages = || {
            [
                Message::Flush("hi".into()),
                Message::Marker("hi".into()),
                Message::Data(5),
                Message::Data(5),
            ]
        };

        let mut writer = mock_node.writer().unwrap();
        for message in messages() {
            writer.push(message).unwrap();
        }
        writer.close().unwrap();
        assert!(writer.push(Message::Data(6)).unwrap_err().is_closed());

        assert_eq!(mock_node.input.read_all().unwrap(), messages());
        assert!(mock_node.input.poll().unwrap_err().is_closed());
    }

    /// Also when we tried before, and were refused.
    #[test]
    fn push_into_a_full_input_waits_then_delivers() {
        for refused_before in [false, true] {
            let mock_node = MockNode {
                input: Receiver::bounded(NonZeroUsize::MIN),
            };
            let mut writer = mock_node.writer().unwrap();
            writer.push(Message::Data(1)).unwrap();
            if refused_before {
                let refused = writer.try_push(Message::Data(2)).unwrap();
                assert_eq!(refused, TryPush::Full(Message::Data(2)));
            }

            // Full: the second push waits for a pop instead of failing or dropping the message.
            let pushing = thread::spawn(move || writer.push(Message::Data(2)).map(|()| writer));
            wait_until(|| mock_node.input.producers_waiting() == 1);
            assert_eq!(mock_node.input.poll().unwrap(), Some(Message::Data(1)));
            let _writer = join_within(pushing).unwrap();
            assert_eq!(
                mock_node.input.poll().unwrap(),
                Some(Message::Data(2)),
                "refused before: {refused_before}"
            );
        }
    }
}
