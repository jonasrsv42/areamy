use crate::graph::marker::{Connection, Unary};
use crate::graph::{self, Get};
use crate::work::DynSink;

/// [`Expects`] pins the data type of an input nothing connects to here, the inputs a [Writer](super::Writer) can
/// feed: `node.expects::<Frame>()`. A type annotation only; it connects nothing.
///
/// Name a side with [crate::At::at_ref]: `node.at_ref::<Left>().expects::<Frame>()`.
pub trait Expects<'params, MessageType: graph::Message> {
    /// Pins the input's data type; connects nothing.
    fn expects<DataType>(&self)
    where
        MessageType: graph::Message<Data = DataType>,
        Self: Get<DynSink<'params, MessageType>, Unary>,
    {
    }
}

impl<NodeType: Connection, MessageType: graph::Message> Expects<'_, MessageType> for NodeType {}
