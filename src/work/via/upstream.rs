use super::UpstreamSink;
use crate::error::Error;
use crate::graph::marker::{Multiplicity, Unary};
use crate::graph::{Add, Select};
use crate::signal::Origin;
use crate::thread::Threaded;
use crate::work::Workable;

/// [`Upstream`] is a work node something can own: a single-sided node, or a node moved
/// at a side with [crate::At::at]. Owning edges ([crate::Via]) and readers
/// ([crate::Reads]) take it through here.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be owned here",
    note = "owning moves the node: move a side with `at`; `at_mut` / `at_ref` only borrow",
    note = "to read without owning, use `tee`",
    note = "its signal must be the owner's: on a mismatch, a `help` below names both"
)]
pub trait Upstream<'params, DataType, SignalType: Origin>: Threaded {
    /// Feeds `sink` (from the node's side) and hands the node over to be owned.
    fn feed(
        self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error>;
}

impl<'params, NodeType, DataType, SignalType> Upstream<'params, DataType, SignalType> for NodeType
where
    NodeType: Workable + Add<UpstreamSink<'params, DataType, SignalType>, Unary> + 'params,
    SignalType: Origin,
{
    fn feed(
        mut self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error> {
        Add::add(&mut self, sink)?;
        Ok(Box::new(self))
    }
}

impl<NodeType: Threaded, MultiplicityType> Threaded for Select<NodeType, MultiplicityType> {
    type ThreadId = NodeType::ThreadId;
}

impl<'params, NodeType, MultiplicityType, DataType, SignalType>
    Upstream<'params, DataType, SignalType> for Select<NodeType, MultiplicityType>
where
    NodeType:
        Workable + Add<UpstreamSink<'params, DataType, SignalType>, MultiplicityType> + 'params,
    MultiplicityType: Multiplicity,
    SignalType: Origin,
{
    fn feed(
        self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error> {
        let mut node = self.into_node();
        Add::add(&mut node, sink)?;
        Ok(Box::new(node))
    }
}
