//! Edge kind markers for async node builders.
//!
//! [`Sync`] and [`Async`] describe the edge type (cross-thread vs local).
//! [`Deferred`] resolves to either based on how the node is wired.
//!
//! Used as type parameters on [`Node`](crate::node::line::poll::builder::node::Node)
//! to select storage and control which wiring methods are available.

use super::null::Null;
use crate::edge::fanout::Fanout;
use crate::graph;
use crate::graph::marker::Connection;
use crate::poll::graph::Reserved;
use crate::poll::input;
use crate::poll::{DynSink, Sink};
use crate::thread::ThreadId;

/// The kind of a poll builder's edge, implemented by the markers [`Sync`], [`Async`],
/// [`Deferred`] and [`Direct`]. It resolves, through GATs, the storage the builder uses for its
/// input, its output and its reserved node.
pub trait Kind: Connection {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId>;
    type Output<'params, MessageType: graph::Message>;
    /// The input's node, reserved at mint: `Deferred` and `Async` hold it; `Sync` keeps it in its
    /// input.
    type Reservation<ThreadIdType: ThreadId>;
}

/// Sync edge — cross-thread, uses [`input::sync::Receiver`]
/// (a [`waking`](crate::edge::waking) edge).
pub struct Sync;

/// Async edge — same-thread, uses [`poll`](super::poll) edges (no Mutex).
pub struct Async;

/// Zero-sized marker indicating that output is provided at build time
/// by a downstream node, not stored in the builder.
#[derive(Default)]
pub struct Linktime;

/// Deferred edge — resolves to [`Sync`] or [`Async`] based on wiring.
pub struct Deferred;

/// Direct output edge — a caller-provided [`Sink`] stored in the builder.
pub struct Direct;

impl Connection for Sync {}
impl Connection for Async {}
impl Connection for Deferred {}
impl Connection for Direct {}

impl Kind for Sync {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::sync::Input<MessageType, ThreadIdType>;
    type Output<'params, MessageType: graph::Message> = Fanout<Box<DynSink<'params, MessageType>>>;
    type Reservation<ThreadIdType: ThreadId> = ();
}

impl Kind for Async {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::r#async::Input<'params, MessageType, ThreadIdType>;
    type Output<'params, MessageType: graph::Message> = Linktime;
    type Reservation<ThreadIdType: ThreadId> = Reserved<ThreadIdType>;
}

impl Kind for Deferred {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> = Null<MessageType>;
    type Output<'params, MessageType: graph::Message> = Null<MessageType>;
    type Reservation<ThreadIdType: ThreadId> = Reserved<ThreadIdType>;
}

impl Kind for Direct {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> = Null<MessageType>;
    type Output<'params, MessageType: graph::Message> =
        Box<dyn Sink<Message = MessageType> + Send + 'params>;
    type Reservation<ThreadIdType: ThreadId> = ();
}
