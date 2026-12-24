use crate::error::Error;
use crate::graph::{Multiplicity, Unary};

mod default;

/// [`Add`] trait is used to create connections between our nodes.
/// it also lets us declare the type of connections that nodes are
/// expected to have through generics with dynamic dispatch.
///
/// [Add] is generic over the connection to allow [Add::add] different types, for example
/// [crate::work::Workable] or [crate::graph::Pushable]. It is also ?Sized because we make liberal use of
/// dynamic dispatch, hence a common pattern is to [Add::add] `dyn Trait`.
///
/// [Add] is generic over [Multiplicity] to allow [Add::add] multiple inbound and outbound
/// connections for a single node. Per default all implementations are [Unary] unless
/// otherwise stated to avoid specifying [Multiplicity] where not necessary.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot take this connection",
    label = "does not accept `{ConnectionType}`",
    note = "a node with several sides needs one named: `.at::<Side>()` (owning) or `.at_mut::<Side>()` (pushing from / scheduling)"
)]
pub trait Add<ConnectionType: ?Sized, MultiplicityType: Multiplicity = Unary> {
    fn add(&mut self, connection: Box<ConnectionType>) -> Result<(), Error>;
}
