use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Add`] gives a node a connection to keep, such as a sink to push its output into or an
/// upstream to schedule. A node implements it for each kind of connection it takes, once per
/// [Multiplicity] that takes one.
///
/// The connection is usually a `dyn` type, so a node keeps connections of different concrete
/// types.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot take this connection",
    label = "does not accept `{ConnectionType}`",
    note = "a node with several inputs or outputs needs one named: `.at(Multiplicity)` (owning) or `.at_mut(Multiplicity)` (pushing from / scheduling)"
)]
pub trait Add<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn add(&mut self, connection: Box<ConnectionType>) -> Result<(), Error>;
}
