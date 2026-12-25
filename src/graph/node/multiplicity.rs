/// A [`Multiplicity`] names one of a node's ends. A node with one end in a direction
/// uses [Unary]; a node with several gives each its own marker, a unit struct, such as the two
/// inputs of a [crate::node::biunion].
pub trait Multiplicity {}

/// [`Unary`] names an end that is the only one in its direction, and the default wherever
/// a type takes a [Multiplicity], such as [crate::graph::In].
#[derive(Clone, Copy)]
pub struct Unary;

/// [Unary] is a [Multiplicity]
impl Multiplicity for Unary {}
