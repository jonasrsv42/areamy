use crate::graph::{BoxAs, Closeable, Pushable, TryPushable};

/// A work [`Sink`]: what a work node pushes into, with or without blocking, and closes. Nodes hold
/// their outputs as [`Sink`]s and real terminal sinks inherit it.
pub trait Sink: TryPushable + Pushable + Closeable {}
impl<T: TryPushable + Pushable + Closeable> Sink for T {}

/// The `dyn` [`Sink`] a work edge is boxed as.
pub type DynSink<'params, MessageType> = dyn Sink<Message = MessageType> + Send + Sync + 'params;

impl<'params, T> BoxAs<DynSink<'params, T::Message>> for T
where
    T: Sink + Send + Sync + 'params,
{
    fn box_as(self) -> Box<DynSink<'params, T::Message>> {
        Box::new(self)
    }
}
