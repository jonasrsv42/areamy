//! What a node is, and how we get connections in and out of it.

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

/// [`Node`] marks a type as a node in our graph. It has no methods, but with it your type gets
/// [At::at] and the other ways to connect it, such as [crate::Writes::writer].
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a graph node",
    note = "a node type of your own says so: `impl graph::Node for MyNode {{}}`"
)]
pub trait Node {}

impl<NodeType: Node + ?Sized> Node for Box<NodeType> {}
