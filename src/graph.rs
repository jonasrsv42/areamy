//! Basic building blocks for declaring and running multithreaded streaming graphs.
//!
//! This module is the shared vocabulary of Areamy: the [marker::Connection] traits every
//! paradigm builds on. Scheduling connections are paradigm-specific
//! ([crate::work::Workable], [crate::pull::Pullable], [crate::poll::Pollable]); dataflow happens
//! through [Pushable] edges.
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
//! For code see source in [tests]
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

mod add;
mod at;
mod box_as;
mod closeable;
mod edge;
mod get;
mod inlet;
pub mod marker;
mod message;
#[cfg(doctest)]
mod misuse;
mod outlet;
mod outputs;
mod pushes;
mod schedule;
mod sink;
#[cfg(any(test, doc))]
pub mod tests;
mod via;

pub use add::Add;
pub use at::{At, Select, SelectMut, SelectRef};
pub use box_as::BoxAs;
pub use closeable::Closeable;
pub use edge::{Edge, In, Out};
pub use get::Get;
pub use inlet::{Inlet, Receivable};
pub use message::Message;
pub use outlet::{Outlet, Pushable, TryPush, TryPushable};
pub use outputs::Outputs;
pub use pushes::Pushes;
pub use schedule::Schedule;
pub use sink::Sink;
pub use via::{Downstream, Via};
