use crate::edge::deadlock::deadlock;
use crate::error::Error;
use crate::graph::marker::{Connection, Unary};
use crate::graph::{self, Closeable, Get, Outlet, Pushable, TryPush, TryPushable};
use crate::message::Message;
use crate::signal::Origin;
use crate::work::{DynSink, Sink};

/// A [`Writer`] pushes into a node's input from outside the graph. See [Writes].
pub struct Writer<'params, MessageType> {
    inner: Box<DynSink<'params, MessageType>>,
}

impl<MessageType> Connection for Writer<'_, MessageType> {}

impl<'params, MessageType> Writer<'params, MessageType> {
    /// Write into `node` with a signal type other than [Trackable](crate::Trackable); otherwise
    /// use [Writes::writer]. Name a side with [crate::At::at_ref].
    pub fn of(node: &impl Get<DynSink<'params, MessageType>, Unary>) -> Result<Self, Error> {
        let inner = node.get()?;
        Ok(Self { inner })
    }
}

/// [`Writes`] opens a [Writer] into a node's input: `let mut input = node.writer()?`.
///
/// Name a side with [crate::At::at_ref]: `node.at_ref::<Left>().writer()?`. The data type is an
/// optional annotation: `node.writer::<Frame>()?`. The signal is [Trackable](crate::Trackable);
/// for another, use [Writer::of].
pub trait Writes<'params> {
    /// Opens a [Writer] into this node's input.
    fn writer<DataType>(&self) -> Result<Writer<'params, Message<DataType>>, Error>
    where
        DataType: Send + Sync + 'static,
        Self: Get<DynSink<'params, Message<DataType>>, Unary>;
}

impl<'params, NodeType: Connection> Writes<'params> for NodeType {
    fn writer<DataType>(&self) -> Result<Writer<'params, Message<DataType>>, Error>
    where
        DataType: Send + Sync + 'static,
        Self: Get<DynSink<'params, Message<DataType>>, Unary>,
    {
        Writer::of(self)
    }
}

/// [`Expects`] pins the data type of an input nothing connects to here, the inputs a [Writer]
/// can feed: `node.expects::<Frame>()`. A type annotation only; it connects nothing.
///
/// Name a side with [crate::At::at_ref]: `node.at_ref::<Left>().expects::<Frame>()`.
pub trait Expects<'params, SignalType> {
    /// Pins the input's data type; connects nothing.
    fn expects<DataType>(&self)
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Get<dyn Sink<Message = Message<DataType, SignalType>> + Send + Sync + 'params, Unary>;
}

// Bounded on the impl, so `&mut` bindings and guards autoderef to the node.
impl<'params, NodeType: Connection, SignalType> Expects<'params, SignalType> for NodeType {
    fn expects<DataType>(&self)
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Get<dyn Sink<Message = Message<DataType, SignalType>> + Send + Sync + 'params, Unary>,
    {
    }
}

impl<MessageType: graph::Message> Outlet for Writer<'_, MessageType> {
    type Message = MessageType;
}

impl<MessageType: graph::Message> TryPushable for Writer<'_, MessageType> {
    fn try_push(&mut self, object: Self::Message) -> Result<TryPush<Self::Message>, Error> {
        self.inner.try_push(object)
    }
}

impl<MessageType: graph::Message> Pushable for Writer<'_, MessageType> {
    /// Blocks while the input is full, logged as "blocked" / "unblocked" so a writer that can
    /// never be drained (say, on its reader's thread) shows up.
    fn push(&mut self, object: Self::Message) -> Result<(), Error> {
        match self.inner.try_push(object)? {
            TryPush::Pushed => Ok(()),
            // Nothing else to do meanwhile, so no yield: block right away, but visibly.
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
    use crate::Trackable;
    use crate::edge::sync::Receiver;
    use crate::edge::sync::tests::{join_within, wait_until};
    use core::num::NonZeroUsize;
    use std::thread;

    struct MockNode {
        input: Receiver<usize, Trackable<&'static str>>,
    }

    impl Connection for MockNode {}

    impl Get<DynSink<'static, Message<usize>>> for MockNode {
        fn get(&self) -> Result<Box<DynSink<'static, Message<usize>>>, Error> {
            Get::get(&self.input)
        }
    }

    #[test]
    fn writer_basic() {
        let mock_node = MockNode {
            input: Receiver::new(),
        };

        let mut writer = mock_node.writer().unwrap();

        writer.push(Message::Data(5)).unwrap();
        writer.push(Message::Data(5)).unwrap();

        assert_eq!(
            mock_node.input.read_all().unwrap(),
            vec![Message::Data(5), Message::Data(5)]
        );
    }

    #[test]
    fn writer_can_flush() {
        let mock_node = MockNode {
            input: Receiver::new(),
        };

        let mut writer = mock_node.writer().unwrap();

        writer.push(Message::Flush("hi".into())).unwrap();

        assert_eq!(
            mock_node.input.read_all().unwrap(),
            vec![Message::Flush("hi".into()),]
        );
    }

    #[test]
    fn writer_can_mark() {
        let mock_node = MockNode {
            input: Receiver::new(),
        };

        let mut writer = mock_node.writer().unwrap();

        writer.push(Message::Marker("hi".into())).unwrap();

        assert_eq!(
            mock_node.input.read_all().unwrap(),
            vec![Message::Marker("hi".into()),]
        );
    }

    #[test]
    fn push_into_a_full_input_waits_then_delivers() {
        let mock_node = MockNode {
            input: Receiver::bounded(NonZeroUsize::MIN),
        };
        let mut writer = mock_node.writer().unwrap();
        writer.push(Message::Data(1)).unwrap();

        // Full: the second push waits for a pop instead of failing or dropping the message.
        let pushing = thread::spawn(move || writer.push(Message::Data(2)).map(|()| writer));
        wait_until(|| mock_node.input.producers_waiting() == 1);
        assert_eq!(mock_node.input.poll().unwrap(), Some(Message::Data(1)));
        let _writer = join_within(pushing).unwrap();
        assert_eq!(mock_node.input.poll().unwrap(), Some(Message::Data(2)));
    }
}
