use crate::error::Error;
use crate::graph;
use crate::thread::Threaded;

mod default;

/// A [`Workable`] is a node that we can schedule. A downstream works its upstreams through this.
///
/// Its [Threaded::ThreadId] is the one thread that is allowed to [Workable::work] on it. By marking
/// nodes like this we don't get threads contending for the same node.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a work node",
    note = "only a whole work node runs here, not a side of one; another kind of node runs its own way, e.g. a poll node by `poll::Thread::add`, a pull chain as `work::Pulled::of(chain)`"
)]
pub trait Workable: Threaded + Send + graph::Node {
    /// Make some progress and return, so that others get a turn. This may block when there is
    /// nothing to do. `Closed` means that the node is done and can be dropped.
    fn work(&mut self) -> Result<(), Error>;
}
