use crate::edge::sync::{Receiver, Sender};
use crate::error::Error;
use crate::graph::marker::Unary;
use crate::graph::{Add, BoxAs, Message, Outputs};

/// A tee [`Reader`] buffers what a node it doesn't own pushes. See [Tees].
pub struct Reader<MessageType> {
    /// Unbounded: the node never waits for this reader, which may be on the node's own thread.
    buffer: Receiver<MessageType>,
}

/// [`Tees`] reads a node's output without owning it: `let mut out = node.tee()?`. The node
/// keeps running where it is; its pushes land in the reader's buffer.
///
/// Name a side with [crate::At::at_mut]: `node.at_mut::<Left>().tee()?`. The data type is an
/// optional annotation: `node.tee::<Frame>()?`. To own and drive the node, use
/// [crate::Reads::reader].
///
/// The tee gets every message the node pushes, signals included. A poll node tees once it has
/// `.output()`.
pub trait Tees: Outputs<Unary> {
    /// Adds a buffered output to this node and returns its reader.
    fn tee<DataType>(&mut self) -> Result<Reader<Self::Message>, Error>
    where
        Self::Message: Message<Data = DataType> + Send + Sync,
        Sender<Self::Message>: BoxAs<Self::Sink>,
    {
        let buffer = Receiver::new();
        Add::add(self, buffer.sender().box_as())?;
        Ok(Reader { buffer })
    }
}

impl<NodeType: Outputs<Unary>> Tees for NodeType {}

impl<MessageType> Reader<MessageType> {
    /// Blocks until the node pushes, then returns the oldest message.
    pub fn read(&mut self) -> Result<MessageType, Error> {
        let output = self.buffer.read_front()?;
        Ok(output)
    }
}

impl<MessageType: Message + Send + Sync> crate::reader::Reader for Reader<MessageType> {
    type Message = MessageType;

    fn read(&mut self) -> Result<Self::Message, Error> {
        Reader::read(self)
    }

    fn poll(&mut self) -> Result<Option<Self::Message>, Error> {
        self.buffer.poll()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::marker::Connection;
    use crate::graph::{Edge, Out};
    use crate::thread::{DefaultThread, Threaded};
    use crate::work::DynSink;
    use crate::{Message, Trackable, Workable};

    struct MockNode {
        output: Message<usize, Trackable<&'static str>>,
        pushable: Vec<Box<DynSink<'static, Message<usize>>>>,
    }

    impl Connection for MockNode {}

    impl Threaded for MockNode {
        type ThreadId = DefaultThread;
    }

    impl Edge<Out> for MockNode {
        type Message = Message<usize, Trackable<&'static str>>;
    }

    impl Workable for MockNode {
        fn work(&mut self) -> Result<(), Error> {
            for pushable in self.pushable.iter_mut() {
                pushable.push(self.output.clone())?;
            }
            Ok(())
        }
    }

    impl Add<DynSink<'static, Message<usize>>> for MockNode {
        fn add(&mut self, pushable: Box<DynSink<'static, Message<usize>>>) -> Result<(), Error> {
            self.pushable.push(pushable);
            Ok(())
        }
    }

    impl Outputs for MockNode {
        type Sink = DynSink<'static, Self::Message>;
    }

    #[test]
    fn reader_basic() {
        let mut mock_node = MockNode {
            output: Message::Data(5),
            pushable: Vec::new(),
        };
        let mut reader = mock_node.tee().unwrap();

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(5));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(5));

        mock_node.output = Message::Data(8);

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(8));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(8));

        mock_node.output = Message::Data(10);

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(10));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(10));
    }

    #[test]
    fn reader_flush() {
        let mut mock_node = MockNode {
            output: Message::Flush("hi".into()),
            pushable: Vec::new(),
        };
        let mut reader = mock_node.tee().unwrap();

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Flush("hi".into()));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Flush("hi".into()));

        mock_node.output = Message::Flush("bye".into());

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Flush("bye".into()));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Flush("bye".into()));
    }

    #[test]
    fn reader_mark() {
        let mut mock_node = MockNode {
            output: Message::Marker("hi".into()),
            pushable: Vec::new(),
        };
        let mut reader = mock_node.tee().unwrap();

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Marker("hi".into()));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Marker("hi".into()));

        mock_node.output = Message::Marker("bye".into());

        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Marker("bye".into()));
        mock_node.work().unwrap();
        assert_eq!(reader.read().unwrap(), Message::Marker("bye".into()));
    }
}
