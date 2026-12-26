use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Get`] is used for retrieving a connection from a node so that we can [Add](crate::graph::Add)
/// it to another, such as getting the input queue of one node and adding it as an output of a
/// different node.
///
/// As with [Add](crate::graph::Add) a common pattern is to [Get::get] a `dyn Trait`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be connected to here",
    label = "has no such connection to give",
    note = "a connection needs one open input or output: name one of several by `node.at_ref(Multiplicity)` (`at` moves the node), or open it, e.g. by `.input()`"
)]
pub trait Get<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn get(&self) -> Result<Box<ConnectionType>, Error>;
}
