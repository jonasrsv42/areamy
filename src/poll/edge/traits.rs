//! Kind markers for poll builders: how each end of a node is wired.
//!
//! Used as type parameters on a builder's `Node`, such as the line's
//! [`Node`](crate::node::line::poll::builder::node::Node), to select storage and control which
//! wiring methods are available.

use super::null::Null;
use crate::edge::fanout::Fanout;
use crate::graph;
use crate::graph::marker::Connection;
use crate::poll::graph::Reserved;
use crate::poll::input;
use crate::poll::{DynSink, Sink};
use crate::thread::ThreadId;

/// How a poll builder's input is wired: [`Deferred`] until it is, then [`Sync`] or [`Async`]. It
/// names the storage the builder keeps for the input and its reserved node.
pub trait InputKind {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId>;
    /// The input's node, reserved at mint: `Deferred` and `Async` hold it; `Sync` keeps it in its
    /// input.
    type Reservation<ThreadIdType: ThreadId>;
}

/// How a poll builder's output is wired: [`Deferred`] until it is, then [`Sync`] or [`Direct`]. It
/// names the storage the builder keeps for the output.
pub trait OutputKind {
    type Output<'params, MessageType: graph::Message>;
}

/// Wired across threads: an input reads a [`waking`](crate::edge::waking) edge that producers
/// push into; an output pushes into every edge added to its [`Fanout`].
pub struct Sync;

/// An input fed by the parents it owns, over same-thread [`poll`](super::poll) edges (no Mutex).
pub struct Async;

/// Not wired yet. An input must be before its node is built. An output may stay so: the node's
/// owner takes it, or, run by its thread, the node drops what it outputs.
pub struct Deferred;

/// An output into one caller-provided [`Sink`], stored in the builder.
pub struct Direct;

impl Connection for Sync {}
impl Connection for Async {}
impl Connection for Deferred {}
impl Connection for Direct {}

impl InputKind for Sync {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::sync::Input<MessageType, ThreadIdType>;
    type Reservation<ThreadIdType: ThreadId> = ();
}

impl InputKind for Async {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::r#async::Input<'params, MessageType, ThreadIdType>;
    type Reservation<ThreadIdType: ThreadId> = Reserved<ThreadIdType>;
}

impl InputKind for Deferred {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> = ();
    type Reservation<ThreadIdType: ThreadId> = Reserved<ThreadIdType>;
}

impl OutputKind for Sync {
    type Output<'params, MessageType: graph::Message> = Fanout<Box<DynSink<'params, MessageType>>>;
}

impl OutputKind for Deferred {
    type Output<'params, MessageType: graph::Message> = Null<MessageType>;
}

impl OutputKind for Direct {
    type Output<'params, MessageType: graph::Message> =
        Box<dyn Sink<Message = MessageType> + Send + 'params>;
}
