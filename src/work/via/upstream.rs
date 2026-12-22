use super::UpstreamSink;
use crate::error::Error;
use crate::graph::marker::{Multiplicity, Unary};
use crate::graph::{Add, Select};
use crate::signal::Origin;
use crate::work::Workable;
use core::marker::PhantomData;

/// [`Upstream`] is a work node something can own: a single-sided node ([Whole]) or a node moved
/// at a side ([Sided], from [crate::At::at]). Owning edges ([crate::Via]) and readers
/// ([crate::Reads]) take it through here.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be owned here",
    note = "owning moves the node: move a side with `at`; `at_mut` / `at_ref` only borrow",
    note = "to read without owning, use `tee`"
)]
pub trait Upstream<'params, DataType, SignalType: Origin, ThreadIdType, ShapeType> {
    /// Feeds `sink` (from the node's side) and hands the node over to be owned.
    fn feed(
        self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = ThreadIdType> + 'params>, Error>;
}

/// [Upstream] shape of a single-sided node.
pub struct Whole;

/// [Upstream] shape of a node moved at a side.
pub struct Sided<MultiplicityType>(PhantomData<MultiplicityType>);

impl<'params, NodeType, DataType, SignalType, ThreadIdType>
    Upstream<'params, DataType, SignalType, ThreadIdType, Whole> for NodeType
where
    NodeType: Workable<ThreadId = ThreadIdType>
        + Add<UpstreamSink<'params, DataType, SignalType>, Unary>
        + 'params,
    SignalType: Origin,
{
    fn feed(
        mut self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = ThreadIdType> + 'params>, Error> {
        Add::add(&mut self, sink)?;
        Ok(Box::new(self))
    }
}

impl<'params, NodeType, MultiplicityType, DataType, SignalType, ThreadIdType>
    Upstream<'params, DataType, SignalType, ThreadIdType, Sided<MultiplicityType>>
    for Select<NodeType, MultiplicityType>
where
    NodeType: Workable<ThreadId = ThreadIdType>
        + Add<UpstreamSink<'params, DataType, SignalType>, MultiplicityType>
        + 'params,
    MultiplicityType: Multiplicity,
    SignalType: Origin,
{
    fn feed(
        self,
        sink: Box<UpstreamSink<'params, DataType, SignalType>>,
    ) -> Result<Box<dyn Workable<ThreadId = ThreadIdType> + 'params>, Error> {
        let mut node = self.into_node();
        Add::add(&mut node, sink)?;
        Ok(Box::new(node))
    }
}
