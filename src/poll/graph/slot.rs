//! The place of a node in its graph. A [Slot] comes with the [Context] of the node. If we need the
//! waker before the thread runs we get a [Reserved] first, and claim its slot when the graph is
//! built.

use super::NodeId;
use crate::poll::Context;
use crate::thread::ThreadId;

use core::marker::PhantomData;
use core::task;

/// A node to be, made before its thread runs. Its waker already works. Waking it early isn't lost,
/// since every node is polled once at the start.
///
/// Only a graph of the same thread type takes it, so this doesn't compile:
///
/// ```compile_fail,E0308
/// use areamy::error::Error;
/// use areamy::poll::{Graph, GraphBuilder, Reserved};
///
/// areamy::thread_id!(Audio, Network);
///
/// struct Claims(Reserved<Audio>);
///
/// impl GraphBuilder<'static, Network> for Claims {
///     fn build(self: Box<Self>, graph: &mut Graph<'static, Network>) -> Result<(), Error> {
///         let _slot = graph.claim(self.0);
///         Ok(())
///     }
/// }
/// ```
pub struct Reserved<ThreadIdType: ThreadId> {
    pub(super) id: NodeId,
    pub(super) waker: task::Waker,
    _thread: PhantomData<fn() -> ThreadIdType>,
}

impl<ThreadIdType: ThreadId> Reserved<ThreadIdType> {
    pub(super) fn new(id: NodeId, waker: task::Waker) -> Self {
        Self {
            id,
            waker,
            _thread: PhantomData,
        }
    }

    /// Wakes the node, from any thread.
    pub fn waker(&self) -> &task::Waker {
        &self.waker
    }
}

/// A place in the graph, and the [Context] its node will be polled with. Adding the node uses it
/// up.
pub struct Slot<ThreadIdType: ThreadId> {
    pub(super) id: NodeId,
    pub(super) cx: Context,
    _thread: PhantomData<fn() -> ThreadIdType>,
}

impl<ThreadIdType: ThreadId> Slot<ThreadIdType> {
    pub(super) fn new(id: NodeId, cx: Context) -> Self {
        Self {
            id,
            cx,
            _thread: PhantomData,
        }
    }

    pub fn cx(&self) -> &Context {
        &self.cx
    }
}
