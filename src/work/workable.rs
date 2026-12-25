use crate::error::Error;
use crate::graph;
use crate::thread::Threaded;

mod default;

/// A [`Workable`] is a node that is scheduled by a call: a downstream works its upstreams through
/// this.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a work node",
    note = "for another kind of node: bridge with a Sync output (`.output()` + `pushes`) from a poll node, or make a pull chain a work node with `work::Pulled::of(chain)`"
)]
pub trait Workable: Threaded + Send + graph::Node {
    fn work(&mut self) -> Result<(), Error>;
}
