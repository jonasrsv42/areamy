use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Get`] asks a node for a connection to give to another, such as the sink that feeds its input.
/// The other node keeps it through [Add](crate::graph::Add).
///
/// The caller picks the kind of connection, usually a `dyn` type (see [crate::graph::BoxAs]), and
/// the [Multiplicity] it is for.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be pushed into here",
    label = "no input at `{MultiplicityType}` takes this",
    note = "a node with several inputs needs one named: `node.at_ref::<Side>()`; `at` would move the node",
    note = "an input may need opening before it takes pushes, e.g. by `.input()`"
)]
pub trait Get<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn get(&self) -> Result<Box<ConnectionType>, Error>;
}
