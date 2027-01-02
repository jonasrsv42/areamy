//! Entry points of pull graphs.

use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::graph::{self, Edge, Get, Out};
use crate::pull::Pullable;
use crate::thread::{ThreadId, Threaded};
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// The start of a [`Pullable`] chain that we push into. Writers push at one end and the chain pulls
/// from the other.
///
/// If the data can be read on demand, like from a file, implement [`Pullable`] instead and skip the
/// buffer.
///
/// ```ignore
/// let source = WriterBuffer::new();
/// let mut input = source.writer::<Frame>()?;
/// let mel = source.via(Line::of(Framer::new()))?.via(Line::of(Mel::new()))?;
/// ```
pub struct WriterBuffer<MessageType, ThreadIdType> {
    pub input: Receiver<MessageType>,

    thread: PhantomData<ThreadIdType>,
}

impl<MessageType, ThreadIdType> WriterBuffer<MessageType, ThreadIdType>
where
    MessageType: graph::Message + Send,
    ThreadIdType: ThreadId,
{
    pub fn new() -> Self {
        Self {
            input: Receiver::new(),
            thread: PhantomData,
        }
    }

    /// A buffer that holds at most `bound` messages, signals included. Writers wait while it is
    /// full, so write from another thread than the one that pulls, otherwise nobody makes room.
    pub fn bounded(bound: NonZeroUsize) -> Self {
        Self {
            input: Receiver::bounded(bound),
            thread: PhantomData,
        }
    }
}

impl<MessageType, ThreadIdType> Default for WriterBuffer<MessageType, ThreadIdType>
where
    MessageType: graph::Message + Send,
    ThreadIdType: ThreadId,
{
    fn default() -> Self {
        Self::new()
    }
}

impl<MessageType, ThreadIdType> graph::Node for WriterBuffer<MessageType, ThreadIdType> {}

impl<ConnectionType, MessageType, ThreadIdType> Get<ConnectionType>
    for WriterBuffer<MessageType, ThreadIdType>
where
    ConnectionType: ?Sized,
    Receiver<MessageType>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input)
    }
}

impl<MessageType, ThreadIdType: ThreadId> Threaded for WriterBuffer<MessageType, ThreadIdType> {
    type ThreadId = ThreadIdType;
}

impl<MessageType: graph::Message, ThreadIdType> Edge<Out>
    for WriterBuffer<MessageType, ThreadIdType>
{
    type Message = MessageType;
}

impl<MessageType, ThreadIdType> Pullable for WriterBuffer<MessageType, ThreadIdType>
where
    MessageType: graph::Message + Send,
    ThreadIdType: ThreadId,
{
    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.input.read_front()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::{Closeable, Pushable, TryPush, TryPushable};
    use crate::tests::support::{DEADLINE, deadline};
    use crate::work::Writer;
    use crate::{DefaultThread, Message};

    #[test]
    fn writer_buffer_can_be_pushed_and_pulled() {
        let _deadline = deadline(DEADLINE);
        let mut buffer = WriterBuffer::<Message<usize, usize>, DefaultThread>::new();
        let mut writer = Writer::of(&buffer).unwrap();

        writer.push(Message::Data(5)).unwrap();
        writer.push(Message::Data(6)).unwrap();

        writer.close().unwrap();

        assert_eq!(buffer.pull().unwrap(), Message::Data(5));
        assert_eq!(buffer.pull().unwrap(), Message::Data(6));
        assert!(buffer.pull().unwrap_err().is_closed());
    }

    #[test]
    fn a_bounded_writer_buffer_refuses_until_pulled() {
        let _deadline = deadline(DEADLINE);
        let mut buffer =
            WriterBuffer::<Message<usize, usize>, DefaultThread>::bounded(NonZeroUsize::MIN);
        let mut writer = Writer::of(&buffer).unwrap();

        assert_eq!(writer.try_push(Message::Data(5)).unwrap(), TryPush::Pushed);
        assert!(matches!(
            writer.try_push(Message::Data(6)).unwrap(),
            TryPush::Full(_)
        ));
        assert_eq!(buffer.pull().unwrap(), Message::Data(5));
        assert_eq!(writer.try_push(Message::Data(6)).unwrap(), TryPush::Pushed);
    }
}
