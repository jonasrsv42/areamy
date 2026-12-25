//! Async poll graph traits.
//!
//! [Upstream] is a parent node: it receives an output edge and adds its nodes to the
//! graph. Child nodes build their parents during
//! [GraphBuilder::build](crate::poll::graph::GraphBuilder::build).

use crate::error::Error;
use crate::graph::{self, Edge, Out};
use crate::poll::edge::Sender;
use crate::poll::graph::Graph;
use crate::thread::{ThreadId, Threaded};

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
    note = "owning moves the node: move one of several ends with `at`; `at_mut` / `at_ref` only borrow",
    note = "a work node can't be owned by a poll node: bridge with a Sync input (`.input()` + `pushes`)",
    note = "a poll node with `.output()` can't also be owned (`via`): feed consumers with `pushes` or `tee`"
)]
pub trait Upstream<'params>: Threaded + Edge<Out> + Send + 'params {
    fn build(
        self: Box<Self>,
        edge: Sender<Self::Message>,
        graph: &mut Graph<'params, Self::ThreadId>,
    ) -> Result<(), Error>;
}

/// A boxed parent: picks a stage at runtime (`Some(mic)` or not), one box at build time.
impl<'params, MessageType, ThreadIdType> Upstream<'params>
    for Box<dyn Upstream<'params, Message = MessageType, ThreadId = ThreadIdType> + 'params>
where
    MessageType: graph::Message + 'params,
    ThreadIdType: ThreadId,
{
    fn build(
        self: Box<Self>,
        edge: Sender<MessageType>,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<(), Error> {
        (*self).build(edge, graph)
    }
}
