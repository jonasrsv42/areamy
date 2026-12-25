//! Streaming graphs whose connections are checked at compile time.
//!
//! We build a [graph] by connecting nodes to each other, and if two nodes don't fit together it
//! doesn't compile. How the nodes are scheduled is up to you. In a [work] graph we block and wait
//! for data, a [poll] graph is async, and [pull] is for the parts that need no synchronization.

// Graph types are deep by nature.
#![allow(clippy::type_complexity)]
// `use std::` means "needs an OS": everything else comes from `core` or `alloc`.
#![deny(
    clippy::std_instead_of_core,
    clippy::std_instead_of_alloc,
    clippy::alloc_instead_of_core
)]

extern crate alloc;

pub mod edge;
pub mod error;
pub mod graph;
pub mod message;
pub mod node;
pub mod poll;
pub mod pull;
pub mod reader;
mod signal;
pub mod thread;
pub mod typing;
pub mod wake;
pub mod work;
pub mod writer;

pub use typing::{Combine, Composable, Contains, Decomposable, Generates};

pub use edge::sync;
pub use error::Error;
pub use graph::{At, Pushes, Via};
pub use graph::{Closeable, Inlet, Outlet, Pushable, Receivable, TryPush, TryPushable};
pub use message::Message;
pub use node::{
    Accept, BifurcationIo, BifurcationRoutine, BiunionIo, BiunionRoutine, Flush, LineIo,
    LineRoutine, Next, Poll, Send, TrySend,
};
pub use node::{bifurcation, biunion};
pub use poll::Pollable;
pub use pull::{PullWriter, Pullable};
pub use reader::Reader;
pub use signal::{Origin, Trackable};
pub use thread::{DefaultThread, Spawn, ThreadBundle, ThreadBundleHandle, ThreadId, Threaded};
pub use work::{Expects, Reads, Schedules, Streams, Tees, Writes};
pub use work::{ThreadStream, ThreadStreamHandle, Workable};

#[cfg(test)]
pub mod tests;
