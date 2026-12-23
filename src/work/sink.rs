use crate::edge::policy::{FollowData, FollowsData};
use crate::graph;
use crate::graph::{BoxAs, Pushable};
use crate::message::Message;
use crate::signal::Origin;

/// A work [`Sink`]: a [graph::Sink] that can also block on [Pushable::push]. Nodes hold their
/// outputs as [`Sink`]s and real terminal sinks inherit it.
pub trait Sink: graph::Sink + Pushable {}
impl<T: graph::Sink + Pushable> Sink for T {}

/// The `dyn` [`Sink`] a work edge is boxed as.
pub type DynSink<'params, MessageType> = dyn Sink<Message = MessageType> + Send + Sync + 'params;

impl<'params, DataType, SignalType> FollowsData for DynSink<'params, Message<DataType, SignalType>>
where
    DataType: 'params,
    SignalType: Origin + 'params,
{
    fn follow_data(this: Box<Self>) -> Box<Self> {
        Box::new(FollowData::new(this))
    }
}

impl<'params, T> BoxAs<DynSink<'params, T::Message>> for T
where
    T: Sink + Send + Sync + 'params,
{
    fn box_as(self) -> Box<DynSink<'params, T::Message>> {
        Box::new(self)
    }
}
