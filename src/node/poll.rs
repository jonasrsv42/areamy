//! What poll nodes are made of. A node is polled in phases: [Feed] takes input, [Drive] runs the
//! routine and [Emit] sends output, all over one shared [NodeState].

mod closed_is_fatal;
mod drive;
mod emit;
mod feed;
pub mod future;
mod into_routine_factory;
mod routine_factory;
mod state;
mod wakers;

use closed_is_fatal::closed_is_fatal;
pub(crate) use drive::Drive;
pub(crate) use emit::Emit;
pub(crate) use feed::{Feed, Open};
pub use into_routine_factory::IntoRoutineFactory;
pub use routine_factory::RoutineFactory;
pub(crate) use state::NodeState;
pub use wakers::Wakers;
