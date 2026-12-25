use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Add`] is used to create connections between our nodes.
///
/// We make liberal use of dynamic dispatch, so a common pattern is to [Add::add] a `dyn Trait`.
/// That way a node can keep connections of different types in one list.
///
/// It is generic over [Multiplicity] for nodes with several inputs or outputs, per default it is
/// [Unary].
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot take this connection",
    label = "does not accept `{ConnectionType}`",
    note = "a node with several inputs or outputs needs one named: `.at(Multiplicity)` (owning) or `.at_mut(Multiplicity)` (pushing from / scheduling)"
)]
pub trait Add<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn add(&mut self, connection: Box<ConnectionType>) -> Result<(), Error>;
}
