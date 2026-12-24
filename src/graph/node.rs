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
/// that has several. The verbs are the methods that wire a graph, such as [`at`](At::at) or
/// `writer`.
///
/// Each verb is implemented once, for every [`Node`], so this marker is what narrows where a verb
/// applies:
///
/// - A reference or a lock guard to a node is not a [`Node`], so a verb called through one is
///   resolved on the node behind it, and its types are inferred from that node.
/// - A verb called on something that is not a node is refused at that call, naming [`Node`],
///   instead of failing further on in what the verb requires.
///
/// Implement it for a hand-written node. It has no methods.
pub trait Node {}

impl<NodeType: Node + ?Sized> Node for Box<NodeType> {}
