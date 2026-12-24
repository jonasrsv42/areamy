//! Nodes with two inputs and one output (Experimental).

mod inputs;
mod io;
mod marker;
pub mod poll;
pub(crate) mod routine;
pub mod work;
pub use inputs::Inputs;
pub use marker::{Left, Right, Side};

pub use io::BiunionIo;
pub use routine::BiunionRoutine;
