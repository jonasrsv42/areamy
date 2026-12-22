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
///
/// The target's data is named through `T`, so it is matched on its own after the bounds
/// below have settled the signal: a data mismatch reads `expected usize, found String`, once.
/// The shape only changes the wording of the error; the order of the bounds changes nothing
/// `scripts/diagnostics-check.sh` sees.
impl<'params, T, DataType, SignalType>
    BoxAs<
        dyn Sink<Message = Message<<T::Message as graph::Message>::Data, SignalType>>
            + Send
            + Sync
            + 'params,
    > for T
where
    T: Sink<Message: graph::Message<Data = DataType>> + Send + Sync + 'params,
    T: Sink<Message = Message<DataType, SignalType>>,
    SignalType: Origin,
{
    fn box_as(self) -> Box<dyn Sink<Message = T::Message> + Send + Sync + 'params> {
        Box::new(self)
    }
}
