//! What the poll nodes share. One borrowed view per phase, [Feed] for an input, [Drive] for Work
//! and [Emit] for Output, over the node's one [NodeState]; and how a node gets its routine,
//! [factory] and [future].

mod drive;
mod emit;
pub mod factory;
mod feed;
pub mod future;
mod state;

pub(crate) use drive::Drive;
pub(crate) use emit::Emit;
pub(crate) use feed::{Feed, Open};
pub(crate) use state::NodeState;
