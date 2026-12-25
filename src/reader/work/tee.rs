use crate::edge::sync::{Receiver, Sender};
use crate::error::Error;
use crate::graph::{Add, BoxAs, Message, Outputs, Unary};

/// Listens in on a node that something else runs.
pub struct Reader<MessageType> {
    /// Unbounded, since we may read on the same thread as the node runs on. If it had to wait for
    /// us then neither would get anywhere.
    buffer: Receiver<MessageType>,
}

/// [`Tees`] lets us listen in on the output of a node without owning it. We get everything it
/// pushes, signals included. It doesn't wait for us, so what we don't read piles up.
///
/// Keep the reader for as long as the node should run. Once it is dropped the next push of the node
/// fails with `Closed`, and then the node closes for everyone else who reads from it too.
///
/// ```ignore
/// let mut out = encoder.tee()?;
/// let mut left = router.at_mut(Left).tee()?;
/// ```
pub trait Tees: Outputs<Unary> {
    fn tee<DataType>(&mut self) -> Result<Reader<Self::Message>, Error>
    where
        Self::Message: Message<Data = DataType> + Send,
        Sender<Self::Message>: BoxAs<Self::Sink>,
    {
        let buffer = Receiver::new();
        Add::add(self, buffer.sender().box_as())?;
        Ok(Reader { buffer })
    }
}

impl<NodeType: Outputs<Unary>> Tees for NodeType {}

impl<MessageType> Reader<MessageType> {
    /// Get the oldest message, waiting for the node to push one if there is none.
    pub fn read(&mut self) -> Result<MessageType, Error> {
        let output = self.buffer.read_front()?;
        Ok(output)
    }
}

impl<MessageType: Message + Send> crate::reader::Reader for Reader<MessageType> {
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
    use crate::graph::{self, Edge, Out};
    use crate::thread::{DefaultThread, Threaded};
    use crate::work::DynSink;
    use crate::{Message, Workable};

    struct MockNode {
        output: Message<usize>,
        pushable: Vec<Box<DynSink<'static, Message<usize>>>>,
    }

    impl graph::Node for MockNode {}

    impl Threaded for MockNode {
        type ThreadId = DefaultThread;
    }

    impl Edge<Out> for MockNode {
        type Message = Message<usize>;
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
