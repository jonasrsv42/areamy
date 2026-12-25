//! Edges are what messages travel through between nodes. Here we have the queues, and the different
//! ways to push into them.

pub(crate) mod deadlock;
pub mod fanout;
pub mod policy;
mod pushes;
pub mod rotate;
pub mod single;
pub mod sync;
pub mod waking;
