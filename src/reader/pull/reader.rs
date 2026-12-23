use crate::error::Error;
use crate::graph;
use crate::graph::marker::Connection;
use crate::pull::Pullable;
use crate::reader;
use crate::thread::{DefaultThread, ThreadId, Threaded};

/// A pull [`Reader`] owns a [Pullable] and pulls it on read.
pub struct Reader<'params, MessageType, ThreadIdType = DefaultThread>
where
    ThreadIdType: ThreadId,
{
    // We store it in the heap to mask the recursive `Pullable` type.
    // If one does not want a heap allocation then reading directly from the pullable is OK.
    pullable: Box<dyn Pullable<ThreadId = ThreadIdType, Message = MessageType> + 'params>,
}

impl<MessageType, ThreadIdType: ThreadId> Connection for Reader<'_, MessageType, ThreadIdType> {}

impl<'params, MessageType> Reader<'params, MessageType, DefaultThread> {
    pub fn new(
        pullable: impl Pullable<ThreadId = DefaultThread, Message = MessageType> + 'params,
    ) -> Self {
        Self {
            pullable: Box::new(pullable),
        }
    }
}

impl<MessageType, ThreadIdType: ThreadId> Threaded for Reader<'_, MessageType, ThreadIdType> {
    type ThreadId = ThreadIdType;
}

impl<MessageType, ThreadIdType> Pullable for Reader<'_, MessageType, ThreadIdType>
where
    MessageType: graph::Message + Send + Sync,
    ThreadIdType: ThreadId,
{
    type Message = MessageType;

    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.pullable.pull()
    }
}

impl<MessageType, ThreadIdType> reader::Reader for Reader<'_, MessageType, ThreadIdType>
where
    MessageType: graph::Message + Send + Sync,
    ThreadIdType: ThreadId,
{
    type Message = MessageType;

    fn read(&mut self) -> Result<Self::Message, Error> {
        Reader::pull(self)
    }

    /// [Pullable] [reader::Reader] is not [reader::Reader::poll]able since it
    /// maintains no buffer.
    fn poll(&mut self) -> Result<Option<Self::Message>, Error> {
        Ok(None)
    }
}
