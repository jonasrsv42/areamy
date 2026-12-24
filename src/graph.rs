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
//! [marker::Connection] marks anything a node can hold, so an owned upstream node is one too. Nodes
//! usually hold connections as `dyn` (see [BoxAs]): one node can then hold different kinds, and
//! an error doesn't spell out the type of the whole graph.
//!
//! [tests] builds a node out of this vocabulary; `src/graph/misuse.rs` holds wiring that must not
//! compile.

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
