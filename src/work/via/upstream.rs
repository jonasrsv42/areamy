use crate::error::Error;
use crate::graph::{Add, Edge, Multiplicity, Out, Select, Unary};
use crate::thread::Threaded;
use crate::work::{DynSink, Workable};

/// An [`Upstream`] is a work node that can be moved into the one that will schedule it.
///
/// If it has several outputs we first pick one with `router.at(Left)`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be owned here",
    note = "only a work node with an output can be owned here; if it has several, move one with `at`: `at_mut` / `at_ref` only borrow",
    note = "to connect without owning, use `pushes`, or `tee` to read, from an open output, e.g. after `.output()`",
    note = "a pull chain goes into a work graph through `work::Pulled::of(chain)`"
)]
pub trait Upstream<'params>: Threaded + Edge<Out> {
    /// Connect the output of the node to `sink`, then hand over the node to its new owner.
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
