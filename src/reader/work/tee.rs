use crate::edge::sync::{Receiver, Sender};
use crate::error::Error;
use crate::graph::marker::{Connection, Unary};
use crate::graph::{Add, BoxAs, Outlet, Outputs};
use crate::message::Message;
use crate::signal::{Origin, Trackable};
use crate::thread::{DefaultThread, Threaded};

/// A tee [`Reader`] buffers what a node it doesn't own pushes. See [Tees].
pub struct Reader<DataType, SignalType = Trackable<&'static str>>
where
    DataType: Send + Sync,
    SignalType: Origin + Send + Sync,
{
    /// Unbounded: read on the producer's own thread, and one `work()` may push past any bound.
    buffer: Receiver<DataType, SignalType>,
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
pub trait Tees<'params, SignalType> {
    /// Adds a buffered output to this node and returns its reader.
    fn tee<DataType>(&mut self) -> Result<Reader<DataType, SignalType>, Error>
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Outputs<Unary>,
        <Self as Outputs<Unary>>::Sink: Outlet<Message = Message<DataType, SignalType>>,
        Sender<DataType, SignalType>: BoxAs<<Self as Outputs<Unary>>::Sink>;
}

impl<'params, NodeType: Connection, SignalType> Tees<'params, SignalType> for NodeType {
    fn tee<DataType>(&mut self) -> Result<Reader<DataType, SignalType>, Error>
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Outputs<Unary>,
        <Self as Outputs<Unary>>::Sink: Outlet<Message = Message<DataType, SignalType>>,
        Sender<DataType, SignalType>: BoxAs<<Self as Outputs<Unary>>::Sink>,
    {
        let buffer = Receiver::new();
        Add::add(self, buffer.sender().box_as())?;
        Ok(Reader { buffer })
    }
}

impl<DataType, SignalType> Reader<DataType, SignalType>
where
    DataType: Send + Sync + 'static,
    SignalType: Origin + Send + Sync + 'static,
{
    /// Blocks until the node pushes, then returns the oldest message.
    pub fn read(&mut self) -> Result<Message<DataType, SignalType>, Error> {
        let output = self.buffer.read_front()?;
        Ok(output)
    }
}

impl<DataType, SignalType> Threaded for Reader<DataType, SignalType>
where
    DataType: Send + Sync,
    SignalType: Origin + Send + Sync,
{
    type ThreadId = DefaultThread;
}

impl<DataType, SignalType> crate::reader::Reader for Reader<DataType, SignalType>
where
    DataType: Send + Sync + 'static,
    SignalType: Origin + Send + Sync + 'static,
{
    type Message = Message<DataType, SignalType>;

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
    use crate::Workable;
    use crate::work::Sink;

    struct MockNode {
        output: Message<usize, Trackable<&'static str>>,
        pushable:
            Vec<Box<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync>>,
    }

    impl Connection for MockNode {}

    impl Threaded for MockNode {
        type ThreadId = DefaultThread;
    }

    impl Workable for MockNode {
        fn work(&mut self) -> Result<(), Error> {
            for pushable in self.pushable.iter_mut() {
                pushable.push(self.output.clone())?;
            }
            Ok(())
        }
    }

    impl Add<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync> for MockNode {
        fn add(
            &mut self,
            pushable: Box<
                dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync,
            >,
        ) -> Result<(), Error> {
            self.pushable.push(pushable);
            Ok(())
        }
    }

    impl Outputs for MockNode {
        type Sink = dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync;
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
