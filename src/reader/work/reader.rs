use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::graph::{Edge, Out};
use crate::message::Message;
use crate::signal::{Origin, Trackable};
use crate::thread::{DefaultThread, ThreadId};
use crate::work::{Upstream, Workable};

/// A [`Reader`] owns a node and works it on read. See [Reads].
#[must_use = "a reader owns the node it drives; dropping it drops the subgraph"]
pub struct Reader<
    'params,
    DataType,
    SignalType = Trackable<&'static str>,
    ThreadIdType = DefaultThread,
> where
    DataType: Send + Sync,
    SignalType: Origin + Send + Sync,
    ThreadIdType: ThreadId,
{
    workable: Box<dyn Workable<ThreadId = ThreadIdType> + 'params>,
    /// Unbounded: read on the producer's own thread, and one `work()` may push past any bound.
    buffer: Receiver<DataType, SignalType>,
}

/// [`Reads`] owns a node and reads its output on this thread: `let mut out = node.reader()?`.
/// [Reader::read] works the node until it has output.
///
/// Reading is owning, so a side is moved with [crate::At::at]:
/// `bifurcation.at::<Right>().reader()?`. The data type is an optional annotation:
/// `node.reader::<Frame>()?`. The thread is [DefaultThread]; for another, use [Reader::of]. To
/// read a node something else owns, use [crate::Tees::tee].
pub trait Reads<'params, SignalType>: Edge<Out> + Sized {
    /// Owns this node and reads its output.
    fn reader<DataType>(self) -> Result<Reader<'params, DataType, SignalType>, Error>
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Upstream<'params, Message = Message<DataType, SignalType>, ThreadId = DefaultThread>;
}

impl<'params, NodeType: Edge<Out>, SignalType> Reads<'params, SignalType> for NodeType {
    fn reader<DataType>(self) -> Result<Reader<'params, DataType, SignalType>, Error>
    where
        DataType: Send + Sync + 'static,
        SignalType: Origin + Send + Sync + 'static,
        Self: Upstream<'params, Message = Message<DataType, SignalType>, ThreadId = DefaultThread>,
    {
        Reader::of(self)
    }
}

impl<'params, DataType, SignalType, ThreadIdType>
    Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Send + Sync + 'static,
    SignalType: Origin + Send + Sync + 'static,
    ThreadIdType: ThreadId,
{
    /// Own and read `node` (or a side moved with [crate::At::at]) on a thread other than
    /// [DefaultThread]; otherwise use [Reads::reader].
    pub fn of(
        node: impl Upstream<'params, Message = Message<DataType, SignalType>, ThreadId = ThreadIdType>,
    ) -> Result<Self, Error> {
        let buffer = Receiver::new();
        let workable = node.feed(Box::new(buffer.sender()))?;
        Ok(Self { workable, buffer })
    }

    /// Works the node until it has output, then returns the oldest message.
    pub fn read(&mut self) -> Result<Message<DataType, SignalType>, Error> {
        let mut output_is_empty = self.buffer.is_empty()?;
        while output_is_empty {
            self.workable.work()?;

            output_is_empty = self.buffer.is_empty()?;
        }

        let output = self.buffer.read_front()?;
        Ok(output)
    }
}

impl<'params, DataType, SignalType, ThreadIdType> crate::reader::Reader
    for Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Send + Sync + 'static,
    SignalType: Origin + Send + Sync + 'static,
    ThreadIdType: ThreadId,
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
    use crate::graph::marker::Connection;
    use crate::graph::{Add, Pushable};
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::node::line::routine::tests::MockLine;
    use crate::thread::Threaded;
    use crate::work::{Bifurcation, Line, Sink};
    use crate::{At, Tees, Via, Writes, bifurcation};
    use alloc::sync::Arc;
    use std::sync::Mutex;

    type Output = Arc<Mutex<Message<usize, Trackable<&'static str>>>>;

    /// Pushes the current `output` on every `work`; the test keeps a handle to change it.
    struct MockNode {
        output: Output,
        pushable:
            Vec<Box<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync>>,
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

    impl Add<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync> for MockNode {
        fn add(
            &mut self,
            closeable: Box<
                dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync,
            >,
        ) -> Result<(), Error> {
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
        pushable:
            Vec<Box<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync>>,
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

    impl Add<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync> for Burst {
        fn add(
            &mut self,
            sink: Box<dyn Sink<Message = Message<usize, Trackable<&'static str>>> + Send + Sync>,
        ) -> Result<(), Error> {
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
        let mut right: Reader<'_, usize, Trackable<&'static str>, OtherThread> =
            Reader::of(router.at::<bifurcation::Right>()).unwrap();

        writer.push(Message::Data(1)).unwrap();

        // Head 1 → 2; right 2 * 3 = 6, left 2 * 2 = 4.
        assert_eq!(right.read().unwrap(), Message::Data(6));
        assert_eq!(left.read().unwrap(), Message::Data(4));
    }
}
