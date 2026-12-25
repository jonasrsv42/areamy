//! Async poll graph traits.
//!
//! [Upstream] is a parent node: it receives an output edge and adds its nodes to the
//! graph. Child nodes build their parents during
//! [GraphBuilder::build](crate::poll::graph::GraphBuilder::build).

use crate::error::Error;
use crate::graph::{Edge, Out};
use crate::poll::edge::Sender;
use crate::poll::graph::Graph;
use crate::thread::Threaded;

/// A poll node something can own: a parent in an async graph.
///
/// Its `Message` is the one its [Out] end holds. A bound can pin just a part of it:
/// `impl Upstream<'params, Message: graph::Message<Data = Vec<i16>>>` leaves the signal open.
///
/// Receives an output edge and adds its nodes to the [Graph]. The child creates the edge and
/// calls [Upstream::build] during its own
/// [GraphBuilder::build](crate::poll::graph::GraphBuilder::build).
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

/// A boxed parent is owned like the node inside. A `dyn` one picks a stage at runtime (`Some(mic)`
/// or not), one box at build time.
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
