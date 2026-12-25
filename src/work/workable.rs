use crate::error::Error;
use crate::graph;
use crate::thread::Threaded;

mod default;

/// A [`Workable`] is a node that is scheduled by a call: a downstream works its upstreams through
/// this.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a work node",
    note = "a pull chain is made one by `work::Pulled::of(chain)`",
    note = "a poll node can't be owned by a work node: bridge with a Sync output (`.output()` + `pushes`)"
)]
pub trait Workable: Threaded + Send + graph::Node {
    fn work(&mut self) -> Result<(), Error>;
}
