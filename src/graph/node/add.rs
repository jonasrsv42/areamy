use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Add`] gives a node a connection to keep, such as a sink to push its output into or an
/// upstream to schedule. A node implements it once per kind of connection it takes, at each
/// [Multiplicity] it takes one.
///
/// The connection is usually a `dyn` type, so a node keeps connections of different concrete types
/// alike.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot take this connection",
    label = "does not accept `{ConnectionType}`",
    note = "a node with several sides needs one named: `.at::<Side>()` (owning) or `.at_mut::<Side>()` (pushing from / scheduling)"
)]
pub trait Add<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn add(&mut self, connection: Box<ConnectionType>) -> Result<(), Error>;
}
