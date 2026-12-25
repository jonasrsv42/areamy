//! A queue that works across threads, with any number of [`Sender`]s and a single [`Receiver`].
//!
//! It closes when the receiver is dropped, or when the last sender is.
//!
//! When a [bounded](Receiver::bounded) queue is full the senders wait. It isn't fair, since a free
//! slot goes to whoever gets there first. Hence a busy sender can starve the others.

mod receiver;
mod sender;
mod shared;
#[cfg(test)]
pub(crate) mod tests;

pub use receiver::Receiver;
pub use sender::Sender;
pub use shared::State;
