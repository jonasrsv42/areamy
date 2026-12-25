//! Upstream nodes that run on the same thread as the node that owns them. Nothing connects them
//! yet, since we make the edges when the graph is built.

use crate::poll::graph::Reserved;
use crate::poll::traits::Upstream;
use crate::thread::ThreadId;
use core::num::NonZeroUsize;

/// The upstream nodes, and the node they will wake.
pub struct Input<'params, MessageType, ThreadIdType: ThreadId> {
    pub parents:
        Vec<Box<dyn Upstream<'params, Message = MessageType, ThreadId = ThreadIdType> + 'params>>,
    pub reserved: Reserved<ThreadIdType>,
    pub bound: Option<NonZeroUsize>,
}
