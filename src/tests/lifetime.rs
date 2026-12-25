//! Routines and messages that borrow from the test's stack.
//!
//! The borrow has to make it from the routine through the node, thread and bundle to the scope. If
//! anything along the way asks for `'static` these tests don't compile.

mod message;
mod mock;
mod poll;
mod pull;
mod reader;
mod work;
mod writer;
