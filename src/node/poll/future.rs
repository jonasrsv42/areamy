//! Run an `async fn` as the routine of a poll node. You write the function, and [FutureRoutine]
//! takes care of wakers, queues and flushing.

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
