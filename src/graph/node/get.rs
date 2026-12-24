use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Get`] asks a node for a connection to give to another, such as the sink that feeds its input.
/// The other node keeps it through [Add](crate::graph::Add).
///
/// The caller picks the kind of connection, usually a `dyn` type (see [crate::graph::BoxAs]), and
/// the [Multiplicity] it is for.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot provide this connection",
    label = "has no `{ConnectionType}`"
)]
pub trait Get<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn get(&self) -> Result<Box<ConnectionType>, Error>;
}
