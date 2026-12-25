use crate::graph::{self, Get, Unary};
use crate::work::DynSink;

/// [`Expects`] tells the compiler what data a node takes, for when nothing that we connect to it
/// does. It does nothing at runtime.
///
/// ```ignore
/// encoder.expects::<Frame>();
/// ```
pub trait Expects<'params, MessageType: graph::Message> {
    fn expects<DataType>(&self)
    where
        MessageType: graph::Message<Data = DataType>,
        Self: Get<DynSink<'params, MessageType>, Unary>,
    {
    }
}

impl<NodeType: graph::Node, MessageType: graph::Message> Expects<'_, MessageType> for NodeType {}
