//! What a poll node keeps for an input until it is built. That is a ready edge if the data comes
//! from another thread, or the upstream nodes themselves if the node owns them.

pub mod r#async;
mod ready;
pub mod sync;

pub(crate) use ready::{Connected, Ready};
