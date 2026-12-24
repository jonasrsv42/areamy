/// A [`Multiplicity`] names one of a node's ends: its side. A node with one end in a direction
/// uses [Unary]; a node with several gives each its own marker, such as the two inputs of a
/// [crate::node::biunion].
pub trait Multiplicity {}

/// [`Unary`] is the side of an end that is the only one in its direction, and the default wherever
/// a side is named.
pub struct Unary {}

/// [Unary] is a [Multiplicity]
impl Multiplicity for Unary {}
