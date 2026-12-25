/// [`Multiplicity`] identifies one of the inputs of a node, or one of its outputs. Most nodes have
/// one of each and are [Unary], but a node with two inputs needs a way to tell them apart, such as
/// `Left` and `Right` of a [crate::node::biunion].
pub trait Multiplicity {}

/// [`Unary`] is the default multiplicity, for when a node has only one input or one output. We can
/// still make many connections to it.
#[derive(Clone, Copy)]
pub struct Unary;

impl Multiplicity for Unary {}
