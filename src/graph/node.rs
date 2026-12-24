//! A node's ends, and what it keeps at them. Everything here names a side, such as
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
