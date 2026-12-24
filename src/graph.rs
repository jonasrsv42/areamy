//! The vocabulary of a streaming graph: nodes, the connections between them, and the verbs that
//! join them.
//!
//! A [Message] is what travels. The rest of the vocabulary splits by whether it names a side:
//!
//! - A **node** has ends, where messages enter and leave it, and keeps something at each. What
//!   describes a node names a side: [Edge] states the message at an end, such as
//!   `Edge<Out<Left>>`, and [Add] stores a connection at one. The side is [marker::Unary], the
//!   default, where a node has one end in that direction.
//! - A **connection** is what runs between nodes at run time. It has no side: an [Outlet] carries
//!   one type of message, and traits such as [Pushable] and [Closeable] say what it can do.
//!
//! The verbs join one end to one end. With [Via] a node owns a node; with [Pushes] a node pushes
//! into a connection it gets from downstream. [At] names one end of a node that has several, so a
//! verb sees a node with one.
//!
//! [marker::Connection] marks anything a node can hold, so an owned upstream node is one too.
//!
//! [tests] builds a node out of this vocabulary; `src/graph/misuse.rs` holds wiring that must not
//! compile.
//!
//! # Scheduling and dispatch
//!
//! Since standard scheduling of work is handled through [crate::work::Workable] edges
//! scheduling becomes a depth first search through the graph towards data. The idea is that we
//! find the shortest path to produce some output. This ***Can*** be useful for latency but can be
//! harmful for throughput. Which is good to be aware of when choosing to use Areamy.
//!
//! We support building hybrid graphs where certain parts are [std::marker::Sync] but others
//! are only [std::marker::Send] where those parts can be lock and dispatch free for performance.
//!
//! The intended use-case for areamy is to support building various on-device streaming machine learning
//! pipelines where each node may be running some data preprocessing, post-processing or model inference
//! and everything is being executed in a low latency streaming fashion.
//!
//! ```bash
//!          (output)
//!         (thread 1)   (thread 2)
//!     (push) ↑ ↓ (work) ↗ (work)
//!            node node → →
//!     (push) ↑ ↗ (work)  ↓
//!            node        ↓
//!     (push) ↑ ↓ (work)  ↓
//!            node  ← ← ← ↓ (push)
//!             ↑  (pull)
//!            node
//!             ↑ (pull)
//!            node
//!           (input)
//! ```
//!
//! Areamy [std::marker::Sync] graphs make liberal use of [Dynamic Dispatch](https://doc.rust-lang.org/1.8.0/book/trait-objects.html#dynamic-dispatch) to
//!
//! 1. Allow [marker::Connection]s of different types to a single node. Many nodes will store a
//!    list of outbound dyn [Pushable] and inbound dyn [crate::work::Workable] that could be different types
//!    of [crate::work::Workable] and [Pushable]. Dynamic dispatch simplifies this.
//! 2. **Improve error messages**. statically dispatched connections will require templating and
//!    the template nesting will grow with the size of the graph causing horrendous type definitions
//!    that causes a headache to read.
//!
//! For [std::marker::Sync] graphs the cost of dynamic dispatch is considered negligible. However,
//! if for some reason a subgraph needs to be as performant as possible, areamy provides a way to
//! build a [crate::pull::Pullable] subgraph that avoids dynamic dispatch and all synchronization primitives. See [crate::node::line::pull::Line]

mod connection;
mod message;
#[cfg(doctest)]
mod misuse;
mod node;
mod pushes;
#[cfg(any(test, doc))]
pub mod tests;
mod via;

pub use connection::{
    BoxAs, Closeable, Inlet, Outlet, Pushable, Receivable, Schedule, Sink, TryPush, TryPushable,
};
pub use message::Message;
pub use node::{Add, At, Edge, Get, In, Out, Outputs, Select, SelectMut, SelectRef};
pub use pushes::Pushes;
pub use via::{Downstream, Via};

/// Type markers.
pub mod marker {
    pub use super::connection::Connection;
    pub use super::node::{Multiplicity, Unary};
}
