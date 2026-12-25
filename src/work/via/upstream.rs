use crate::error::Error;
use crate::graph::{Add, Edge, Multiplicity, Out, Select, Unary};
use crate::thread::Threaded;
use crate::work::{DynSink, Workable};

/// [`Upstream`] is a work node something can own: a single-sided node, or a node moved
/// at a side with [crate::At::at]. Owning edges ([crate::Via]) and readers
/// ([crate::Reads]) take it through here.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be owned here",
    note = "owning moves the node: move a side with `at`; `at_mut` / `at_ref` only borrow",
    note = "to read without owning, use `tee`",
    note = "a poll node can't be owned by a work node: bridge with a Sync output (`.output()` + `pushes`)",
    note = "a work node runs its routine, so the routine must be one, e.g. by `impl LineRoutine<In, Out>`"
)]
pub trait Upstream<'params>: Threaded + Edge<Out> {
    /// Feeds `sink` (from the node's side) and hands the node over to be owned.
    fn feed(
        self,
        sink: Box<DynSink<'params, Self::Message>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error>;
}

#[diagnostic::do_not_recommend]
impl<'params, NodeType> Upstream<'params> for NodeType
where
    NodeType: Workable
        + Edge<Out>
        + Add<DynSink<'params, <NodeType as Edge<Out>>::Message>, Unary>
        + 'params,
{
    fn feed(
        mut self,
        sink: Box<DynSink<'params, Self::Message>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error> {
        Add::add(&mut self, sink)?;
        Ok(Box::new(self))
    }
}

impl<NodeType: Threaded, MultiplicityType> Threaded for Select<NodeType, MultiplicityType> {
    type ThreadId = NodeType::ThreadId;
}

#[diagnostic::do_not_recommend]
impl<'params, NodeType, MultiplicityType> Upstream<'params> for Select<NodeType, MultiplicityType>
where
    NodeType: Workable
        + Edge<Out<MultiplicityType>>
        + Add<DynSink<'params, <NodeType as Edge<Out<MultiplicityType>>>::Message>, MultiplicityType>
        + 'params,
    MultiplicityType: Multiplicity,
{
    fn feed(
        self,
        sink: Box<DynSink<'params, Self::Message>>,
    ) -> Result<Box<dyn Workable<ThreadId = Self::ThreadId> + 'params>, Error> {
        let mut node = self.into_node();
        Add::add(&mut node, sink)?;
        Ok(Box::new(node))
    }
}
