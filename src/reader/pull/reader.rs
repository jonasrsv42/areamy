use crate::error::Error;
use crate::graph::marker::Connection;
use crate::message::Message;
use crate::pull::Pullable;
use crate::reader;
use crate::signal::{Origin, Trackable};
use crate::thread::{DefaultThread, ThreadId, Threaded};

pub struct Reader<
    'params,
    DataType,
    SignalType = Trackable<&'static str>,
    ThreadIdType = DefaultThread,
> where
    DataType: Sync + Send,
    SignalType: Origin,
    ThreadIdType: ThreadId,
{
    // We store it in the heap to mask the recursive `Pullable` type.
    // If one does not want a heap allocation then reading directly from the pullable is OK.
    pullable: Box<
        dyn Pullable<ThreadId = ThreadIdType, Message = Message<DataType, SignalType>> + 'params,
    >,
}

impl<'params, DataType, SignalType, ThreadIdType> Connection
    for Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Sync + Send,
    SignalType: Origin,
    ThreadIdType: ThreadId,
{
}

impl<'params, DataType, SignalType> Reader<'params, DataType, SignalType, DefaultThread>
where
    DataType: Sync + Send,
    SignalType: Origin,
{
    pub fn new(
        pullable: impl Pullable<ThreadId = DefaultThread, Message = Message<DataType, SignalType>>
        + 'params,
    ) -> Self {
        Self {
            pullable: Box::new(pullable),
        }
    }
}

impl<'params, DataType, SignalType, ThreadIdType> Threaded
    for Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Sync + Send,
    SignalType: Origin,
    ThreadIdType: ThreadId,
{
    type ThreadId = ThreadIdType;
}

impl<'params, DataType, SignalType, ThreadIdType> Pullable
    for Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Sync + Send,
    SignalType: Origin,
    ThreadIdType: ThreadId,
{
    type Message = Message<DataType, SignalType>;

    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.pullable.pull()
    }
}

impl<'params, DataType, SignalType, ThreadIdType> reader::Reader
    for Reader<'params, DataType, SignalType, ThreadIdType>
where
    DataType: Sync + Send,
    SignalType: Origin,
    ThreadIdType: ThreadId,
{
    type Message = Message<DataType, SignalType>;

    fn read(&mut self) -> Result<Self::Message, Error> {
        Reader::pull(self)
    }

    /// [Pullable] [reader::Reader] is not [reader::Reader::poll]able since it
    /// maintains no buffer.
    fn poll(&mut self) -> Result<Option<Self::Message>, Error> {
        Ok(None)
    }
}
