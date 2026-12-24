//! A node, its ends, and what it keeps at them. What describes an end names a side, such as
//! [`Edge<Out<Left>>`](Edge).

mod add;
mod at;
mod edge;
mod get;
mod multiplicity;
mod outputs;

pub use add::Add;
pub use at::{At, Select, SelectMut, SelectRef};
pub use edge::{Edge, In, Out};
pub use get::Get;
pub use multiplicity::{Multiplicity, Unary};
pub use outputs::Outputs;

/// A [`Node`] is a value the graph's verbs are called on, such as a line, or one side of a node
/// that has several. A reference or a lock guard to a node is not a [`Node`], so a verb called
/// through one reaches the node behind it.
///
/// Implement it for a hand-written node. It has no methods.
pub trait Node {}

impl<NodeType: Node + ?Sized> Node for Box<NodeType> {}
