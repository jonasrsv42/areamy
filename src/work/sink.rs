use crate::edge::policy::{FollowData, FollowsData};
use crate::graph;
use crate::graph::{BoxAs, Pushable};
use crate::message::Message;
use crate::signal::Origin;

/// A work [`Sink`]: a [graph::Sink] that can also block on [Pushable::push]. Nodes hold their
/// outputs as [`Sink`]s and real terminal sinks inherit it.
pub trait Sink: graph::Sink + Pushable {}
impl<T: graph::Sink + Pushable> Sink for T {}

/// A boxed work [`Sink`], as nodes hold their outputs.
pub type DynSink<'params, DataType, SignalType> =
    Box<dyn Sink<Message = Message<DataType, SignalType>> + Send + Sync + 'params>;

impl<'params, DataType, SignalType> FollowsData
    for dyn Sink<Message = Message<DataType, SignalType>> + Send + Sync + 'params
where
    DataType: 'params,
    SignalType: Origin + 'params,
{
    fn follow_data(this: Box<Self>) -> Box<Self> {
        Box::new(FollowData::new(this))
    }
}

/// Anything that is a work [`Sink`] boxes as one.
impl<'params, T> BoxAs<dyn Sink<Message = T::Message> + Send + Sync + 'params> for T
where
    T: Sink + Send + Sync + 'params,
{
    fn box_as(self) -> Box<dyn Sink<Message = T::Message> + Send + Sync + 'params> {
        Box::new(self)
    }
}
