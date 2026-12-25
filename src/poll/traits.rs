use crate::error::Error;
use crate::graph::{Edge, Out};
use crate::poll::edge::Sender;
use crate::poll::graph::Graph;
use crate::thread::Threaded;

/// A poll node that can be owned by the node it feeds.
///
/// We build a graph from the bottom up. The node downstream makes an edge and hands it to the node
/// it owns, and that one adds itself to the [Graph] and pushes into the edge.
///
/// A bound can fix the data but leave the signal open, as in `impl Upstream<'params, Message:
/// graph::Message<Data = Vec<i16>>>`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be owned by a poll node",
    note = "only a whole poll node can be owned here, moved rather than borrowed, and before its output is opened, e.g. by `.output()`",
    note = "to connect without owning, use `pushes` from an open output into an open input, e.g. after `.input()`"
)]
pub trait Upstream<'params>: Threaded + Edge<Out> + Send + 'params {
    fn build(
        self: Box<Self>,
        edge: Sender<Self::Message>,
        graph: &mut Graph<'params, Self::ThreadId>,
    ) -> Result<(), Error>;
}

/// Lets us pick a stage at runtime. Box either node as a `dyn` [Upstream] and own that.
impl<'params, NodeType> Upstream<'params> for Box<NodeType>
where
    NodeType: Upstream<'params> + ?Sized,
{
    fn build(
        self: Box<Self>,
        edge: Sender<Self::Message>,
        graph: &mut Graph<'params, Self::ThreadId>,
    ) -> Result<(), Error> {
        NodeType::build(*self, edge, graph)
    }
}
