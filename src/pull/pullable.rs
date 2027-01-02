use crate::error::Error;
use crate::graph::{Edge, Out};
use crate::thread::Threaded;

mod default;

/// [`Pullable`] combines [crate::work::Workable] and [crate::graph::Pushable] in being both a
/// scheduling and dataflow connection. As with [crate::work::Workable] only the thread of its
/// [Threaded::ThreadId] may schedule it, and when we do it yields its [Edge::Message].
///
/// A [Pullable] is less flexible but is useful to declare line segments in the graph. It lets
/// us skip the synchronization parts of [crate::graph::Pushable] connections.
///
/// TL;DR it lets us skip a few mutexes, condvars and moves.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be pulled",
    note = "only a source or a pull line with a parent can be pulled: work and poll nodes are scheduled differently, so they can't come before a pull line",
    note = "a `pull::Line::of(routine)` gets its parent from `source.via(line)`"
)]
pub trait Pullable: Threaded + Edge<Out, Message: Send> + Send {
    /// Get the next message, pulling on the nodes before us until there is one. `Closed` once there
    /// are no more.
    fn pull(&mut self) -> Result<Self::Message, Error>;
}
