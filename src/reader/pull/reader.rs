use crate::error::Error;
use crate::graph;
use crate::graph::marker::Connection;
use crate::pull::Pullable;
use crate::reader;
use crate::thread::{DefaultThread, Threaded};

/// A pull [`Reader`] owns a [Pullable] on the [DefaultThread] and pulls it on read.
pub struct Reader<'params, MessageType> {
    // We store it in the heap to mask the recursive `Pullable` type.
    // If one does not want a heap allocation then reading directly from the pullable is OK.
    pullable: Box<dyn Pullable<ThreadId = DefaultThread, Message = MessageType> + 'params>,
}

impl<MessageType> Connection for Reader<'_, MessageType> {}

impl<'params, MessageType> Reader<'params, MessageType> {
    pub fn new(
        pullable: impl Pullable<ThreadId = DefaultThread, Message = MessageType> + 'params,
    ) -> Self {
        Self {
            pullable: Box::new(pullable),
        }
    }
}

impl<MessageType> Threaded for Reader<'_, MessageType> {
    type ThreadId = DefaultThread;
}

impl<MessageType: graph::Message + Send + Sync> Pullable for Reader<'_, MessageType> {
    type Message = MessageType;

    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.pullable.pull()
    }
}

impl<MessageType: graph::Message + Send + Sync> reader::Reader for Reader<'_, MessageType> {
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
