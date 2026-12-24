//! Kind markers for poll builders: how each end of a node is wired.
//!
//! Used as type parameters on a builder's `Node`, such as the line's
//! [`Node`](crate::node::line::poll::builder::node::Node), to select storage and control which
//! wiring methods are available.

use super::null::Null;
use crate::edge::fanout::Fanout;
use crate::edge::single::Single;
use crate::graph;
use crate::poll::graph::Reserved;
use crate::poll::input;
use crate::poll::{DynSink, Sink};
use crate::thread::ThreadId;

/// How a poll builder's input is wired: [`Deferred`] until it is, then a wired kind such as
/// [`Sync`] or [`Async`]. It names the storage the builder keeps for the input, the input's
/// reserved node included.
pub trait InputKind: 'static {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId>;
}

/// How a poll builder's output is wired: [`Deferred`] until it is, then a kind such as [`Sync`]
/// or [`Direct`]. It names the storage the builder keeps for the output, and what the node
/// drains into.
pub trait OutputKind: 'static {
    type Output<'params, MessageType: graph::Message>: Into<Self::Built<'params, MessageType>>;
    /// What the output becomes when its node is built. It can hold a message, so it is made on the
    /// poll thread, and the builder is [Send] even for data that isn't.
    type Built<'params, MessageType: graph::Message>;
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

impl InputKind for Sync {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::sync::Input<MessageType, ThreadIdType>;
}

impl InputKind for Async {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        input::r#async::Input<'params, MessageType, ThreadIdType>;
}

impl InputKind for Deferred {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId> =
        Reserved<ThreadIdType>;
}

impl OutputKind for Sync {
    type Output<'params, MessageType: graph::Message> = Fanout<Box<DynSink<'params, MessageType>>>;
    type Built<'params, MessageType: graph::Message> = Self::Output<'params, MessageType>;
}

impl OutputKind for Deferred {
    type Output<'params, MessageType: graph::Message> = Null<MessageType>;
    type Built<'params, MessageType: graph::Message> = Single<Self::Output<'params, MessageType>>;
}

impl OutputKind for Direct {
    type Output<'params, MessageType: graph::Message> =
        Box<dyn Sink<Message = MessageType> + Send + 'params>;
    type Built<'params, MessageType: graph::Message> = Single<Self::Output<'params, MessageType>>;
}
