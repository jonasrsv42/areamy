//! What the poll nodes share. One borrowed view per phase, [Feed] for an input, [Drive] for Work
//! and [Emit] for Output, over the node's one [NodeState]; and how a node gets its
//! routine, from a [RoutineFactory] or an async fn ([future]).

mod drive;
mod emit;
mod feed;
pub mod future;
mod into_routine_factory;
mod routine_factory;
mod state;
mod wakers;

pub(crate) use drive::Drive;
pub(crate) use emit::Emit;
pub(crate) use feed::{Feed, Open};
pub use into_routine_factory::IntoRoutineFactory;
pub use routine_factory::RoutineFactory;
pub(crate) use state::NodeState;
pub use wakers::Wakers;
