//! An async fn as a poll node's routine: a [FutureRoutine], made by its [Factory], runs the
//! [Futures] from the node's [Receivers] to its [Senders].

mod factory;
mod futures;
pub mod once;
mod receivers;
mod routine;
mod senders;

pub use factory::Factory;
pub use futures::Futures;
pub use receivers::Receivers;
pub use routine::FutureRoutine;
pub use senders::Senders;
