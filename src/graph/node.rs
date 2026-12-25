//! A node, its ends, and what it keeps at them. What describes an end names its [Multiplicity],
//! such as [`Edge<Out<Left>>`](Edge).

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

/// A [`Node`] is a value that [`at`](At::at) and the verbs a runtime adds, such as `writer` or
/// `stream`, are called on. It is a node, such as a line, or what stands in for one, such as one
/// end of it or a channel end that feeds its input.
///
/// Each of those verbs is implemented once, for every [`Node`], so this marker is what narrows
/// where they apply:
///
/// - A reference or a lock guard to a node is not a [`Node`], so a verb called through one is
///   resolved on the node behind it, and its types are inferred from that node.
/// - Called on something that is not a node, such a verb is refused at that call, naming
///   [`Node`], instead of failing further on in what it requires.
///
/// Implement it for a hand-written node. It has no methods.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a graph node",
    note = "a node type of your own says so: `impl graph::Node for MyNode {{}}`"
)]
pub trait Node {}

impl<NodeType: Node + ?Sized> Node for Box<NodeType> {}
