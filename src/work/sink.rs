use crate::graph::{BoxAs, Closeable, Pushable, TryPushable};

/// A work [`Sink`] is anything we can push into and close. If it is full we can choose to wait for
/// room.
pub trait Sink: TryPushable + Pushable + Closeable {}
impl<T: TryPushable + Pushable + Closeable> Sink for T {}

/// The outputs of a node can all be of different types, so this is the one type we erase them to.
pub type DynSink<'params, MessageType> = dyn Sink<Message = MessageType> + Send + Sync + 'params;

impl<'params, T> BoxAs<DynSink<'params, T::Message>> for T
where
    T: Sink + Send + Sync + 'params,
{
    fn box_as(self) -> Box<DynSink<'params, T::Message>> {
        Box::new(self)
    }
}
