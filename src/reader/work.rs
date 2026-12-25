//! Two ways to read a work graph. [Reads] owns a node and drives it, [Tees] listens in on a node
//! that something else drives.

mod reader;
pub mod tee;

pub use reader::{Reader, Reads};
pub use tee::Tees;
