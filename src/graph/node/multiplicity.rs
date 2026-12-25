/// [`Multiplicity`] is an identifier of a connection of a node. Most nodes have one input and one
/// output and are [Unary], but a node with two inputs needs a way to tell them apart, such as
/// `Left` and `Right` of a [crate::node::biunion].
pub trait Multiplicity {}

/// [`Unary`] is the default multiplicity, implying that there is only one.
#[derive(Clone, Copy)]
pub struct Unary;

impl Multiplicity for Unary {}
