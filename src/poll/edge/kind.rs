//! How the input or output of a poll node is connected, as a type. A node whose input isn't
//! connected yet has another type than one whose input is, so running it too early doesn't compile.

use super::null::Null;
use crate::edge::fanout::Fanout;
use crate::edge::single::Single;
use crate::graph;
use crate::poll::graph::Reserved;
use crate::poll::input;
use crate::poll::{DynSink, Sink};
use crate::thread::ThreadId;

/// How an input is connected, which decides what the node stores for it until it is built.
pub trait InputKind: 'static {
    type Input<'params, MessageType: graph::Message, ThreadIdType: ThreadId>;
}

/// How an output is connected, which decides what the node stores for it and what it pushes into
/// once it runs.
pub trait OutputKind: 'static {
    type Output<'params, MessageType: graph::Message>: Into<Self::Built<'params, MessageType>>;
    /// The output once its node runs. It can hold on to a message, so we make it on the poll
    /// thread. That way the node is [Send] even if its data isn't.
    type Built<'params, MessageType: graph::Message>;
}

/// Connected through thread-safe edges, so the other side can live on any thread.
pub struct Sync;

/// An input fed by upstream nodes that the node owns. They run on the same thread, so there is no
/// lock between them.
pub struct Async;

/// Not connected yet. An input has to be before its node can run. An output can stay like this.
/// Either a node downstream takes ownership of the node and connects it, or its messages are
/// dropped.
pub struct Deferred;

/// An output into exactly one [`Sink`]. Nothing is copied, so the data does not need to be [Clone].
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
