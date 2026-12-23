use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::graph::{Edge, Message, Out};
use crate::thread::{DefaultThread, ThreadId};
use crate::work::{Upstream, Workable};

/// A [`Reader`] owns a node and works it on read. See [Reads].
#[must_use = "a reader owns the node it drives; dropping it drops the subgraph"]
pub struct Reader<'params, MessageType, ThreadIdType = DefaultThread>
where
    ThreadIdType: ThreadId,
{
    workable: Box<dyn Workable<ThreadId = ThreadIdType> + 'params>,
    /// Unbounded: read on the producer's own thread, and one `work()` may push past any bound.
    buffer: Receiver<MessageType>,
}

/// [`Reads`] owns a node and reads its output on this thread: `let mut out = node.reader()?`.
/// [Reader::read] works the node until it has output.
///
/// Reading is owning, so a side is moved with [crate::At::at]:
/// `bifurcation.at::<Right>().reader()?`. The data type is an optional annotation:
/// `node.reader::<Frame>()?`. The thread is [DefaultThread]; for another, use [Reader::of]. To
/// read a node something else owns, use [crate::Tees::tee].
pub trait Reads: Edge<Out> + Sized {
    /// Owns this node and reads its output.
    fn reader<'params, DataType>(self) -> Result<Reader<'params, Self::Message>, Error>
    where
        Self::Message: Message<Data = DataType> + Send + Sync + 'params,
        Self: Upstream<'params, ThreadId = DefaultThread>,
    {
        Reader::of(self)
    }
}

impl<NodeType: Edge<Out>> Reads for NodeType {}

impl<'params, MessageType, ThreadIdType> Reader<'params, MessageType, ThreadIdType>
where
    MessageType: Message + Send + Sync + 'params,
    ThreadIdType: ThreadId,
{
    /// Own and read `node` (or a side moved with [crate::At::at]) on a thread other than
    /// [DefaultThread]; otherwise use [Reads::reader].
    pub fn of(
        node: impl Upstream<'params, Message = MessageType, ThreadId = ThreadIdType>,
    ) -> Result<Self, Error> {
        let buffer = Receiver::new();
        let workable = node.feed(Box::new(buffer.sender()))?;
        Ok(Self { workable, buffer })
    }
}

impl<MessageType, ThreadIdType: ThreadId> Reader<'_, MessageType, ThreadIdType> {
    /// Works the node until it has output, then returns the oldest message.
    pub fn read(&mut self) -> Result<MessageType, Error> {
        let mut output_is_empty = self.buffer.is_empty()?;
        while output_is_empty {
            self.workable.work()?;

            output_is_empty = self.buffer.is_empty()?;
        }

        let output = self.buffer.read_front()?;
        Ok(output)
    }
}

impl<MessageType, ThreadIdType> crate::reader::Reader for Reader<'_, MessageType, ThreadIdType>
where
    MessageType: Message + Send + Sync,
    ThreadIdType: ThreadId,
{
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
    use crate::graph::{Add, Pushable};
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::node::line::routine::tests::MockLine;
    use crate::thread::Threaded;
    use crate::work::{Bifurcation, DynSink, Line};
    use crate::{At, Message, Tees, Trackable, Via, Writes, bifurcation};
    use alloc::sync::Arc;
    use std::sync::Mutex;

    type Output = Arc<Mutex<Message<usize, Trackable<&'static str>>>>;

    /// Pushes the current `output` on every `work`; the test keeps a handle to change it.
    struct MockNode {
        output: Output,
        pushable: Vec<Box<DynSink<'static, Message<usize>>>>,
    }

    impl MockNode {
        fn new(output: Message<usize, Trackable<&'static str>>) -> (Self, Output) {
            let output = Arc::new(Mutex::new(output));
            let node = Self {
                output: output.clone(),
                pushable: Vec::new(),
            };
            (node, output)
        }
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
            let output = self.output.lock().unwrap().clone();
            for pushable in self.pushable.iter_mut() {
                pushable.push(output.clone())?;
            }
            Ok(())
        }
    }

    impl Add<DynSink<'static, Message<usize>>> for MockNode {
        fn add(&mut self, closeable: Box<DynSink<'static, Message<usize>>>) -> Result<(), Error> {
            self.pushable.push(closeable);
            Ok(())
        }
    }

    #[test]
    fn reader_basic() {
        let (mock_node, output) = MockNode::new(Message::Data(5));
        let mut reader = mock_node.reader().unwrap();

        assert_eq!(reader.read().unwrap(), Message::Data(5));
        assert_eq!(reader.read().unwrap(), Message::Data(5));

        *output.lock().unwrap() = Message::Data(8);

        assert_eq!(reader.read().unwrap(), Message::Data(8));
        assert_eq!(reader.read().unwrap(), Message::Data(8));

        *output.lock().unwrap() = Message::Data(10);

        assert_eq!(reader.read().unwrap(), Message::Data(10));
        assert_eq!(reader.read().unwrap(), Message::Data(10));
    }

    #[test]
    fn reader_flush() {
        let (mock_node, output) = MockNode::new(Message::Flush("hi".into()));
        let mut reader = mock_node.reader().unwrap();

        assert_eq!(reader.read().unwrap(), Message::Flush("hi".into()));
        assert_eq!(reader.read().unwrap(), Message::Flush("hi".into()));

        *output.lock().unwrap() = Message::Flush("bye".into());

        assert_eq!(reader.read().unwrap(), Message::Flush("bye".into()));
        assert_eq!(reader.read().unwrap(), Message::Flush("bye".into()));
    }

    #[test]
    fn reader_mark() {
        let (mock_node, output) = MockNode::new(Message::Marker("hi".into()));
        let mut reader = mock_node.reader().unwrap();

        assert_eq!(reader.read().unwrap(), Message::Marker("hi".into()));
        assert_eq!(reader.read().unwrap(), Message::Marker("hi".into()));

        *output.lock().unwrap() = Message::Marker("bye".into());

        assert_eq!(reader.read().unwrap(), Message::Marker("bye".into()));
        assert_eq!(reader.read().unwrap(), Message::Marker("bye".into()));
    }

    /// Pushes two messages per work, so a `read` leaves one buffered.
    struct Burst {
        pushable: Vec<Box<DynSink<'static, Message<usize>>>>,
    }

    impl Connection for Burst {}

    impl Threaded for Burst {
        type ThreadId = DefaultThread;
    }

    impl Edge<Out> for Burst {
        type Message = Message<usize, Trackable<&'static str>>;
    }

    impl Workable for Burst {
        fn work(&mut self) -> Result<(), Error> {
            for pushable in self.pushable.iter_mut() {
                pushable.push(Message::Data(1))?;
                pushable.push(Message::Data(2))?;
            }
            Ok(())
        }
    }

    impl Add<DynSink<'static, Message<usize>>> for Burst {
        fn add(&mut self, sink: Box<DynSink<'static, Message<usize>>>) -> Result<(), Error> {
            self.pushable.push(sink);
            Ok(())
        }
    }

    /// `poll` returns what a `read` left buffered, without working the node.
    #[test]
    fn poll_returns_buffered_output() {
        let mut reader = Burst {
            pushable: Vec::new(),
        }
        .reader()
        .unwrap();
        assert_eq!(crate::reader::Reader::poll(&mut reader).unwrap(), None);

        assert_eq!(reader.read().unwrap(), Message::Data(1));
        assert_eq!(
            crate::reader::Reader::poll(&mut reader).unwrap(),
            Some(Message::Data(2))
        );
        assert_eq!(crate::reader::Reader::poll(&mut reader).unwrap(), None);
    }

    crate::thread_id!(OtherThread);

    /// [Reader::of] owns a side moved with `at`, on a thread other than [DefaultThread].
    #[test]
    fn reader_of_a_side_on_another_thread() {
        let head = Line::of(MockLine::new());
        let mut writer = head.writer().unwrap();
        let mut router = head.via(Bifurcation::of(MockBifurcation::new())).unwrap();
        let mut left = router.at_mut::<bifurcation::Left>().tee::<usize>().unwrap();
        let mut right: Reader<'_, Message<usize>, OtherThread> =
            Reader::of(router.at::<bifurcation::Right>()).unwrap();

        writer.push(Message::Data(1)).unwrap();

        // Head 1 → 2; right 2 * 3 = 6, left 2 * 2 = 4.
        assert_eq!(right.read().unwrap(), Message::Data(6));
        assert_eq!(left.read().unwrap(), Message::Data(4));
    }
}
