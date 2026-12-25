use crate::error::Error;
use crate::graph;
use crate::thread::Threaded;

mod default;

/// A [`Workable`] is a node that is scheduled by a call: a downstream works its upstreams through
/// this.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a work node",
    note = "only a whole work node runs here, not a side of one; another kind runs its own way, e.g. a poll node by `poll::Thread::add`, a pull chain as `work::Pulled::of(chain)`"
)]
pub trait Workable: Threaded + Send + graph::Node {
    fn work(&mut self) -> Result<(), Error>;
}
