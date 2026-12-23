//! Unified async node builder parameterized by edge kind markers.
//!
//! Use [`Node`](node::Node) via [`Thread::line`](crate::poll::Thread::line), or
//! `thread.builder().line()` to bound its inputs or set its [`Budget`](crate::poll::Budget)
//! first. [`node`] lists how its edges resolve.

pub mod node;
pub mod options;
pub mod types;

#[cfg(test)]
mod tests;
