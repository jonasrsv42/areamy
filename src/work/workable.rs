use crate::error::Error;
use crate::graph::marker::Connection;
use crate::thread::Threaded;

mod default;

/// A [`Workable`] is a [Connection] in our graph that is used for scheduling.
/// A downstream works its upstreams through this.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a work node",
    note = "a poll node can't be owned by a work node: bridge with a Sync output (`.output()` + `pushes`)"
)]
pub trait Workable: Threaded + Send + Connection {
    fn work(&mut self) -> Result<(), Error>;
}
