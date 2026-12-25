//! Parents that run on the same thread as their node. Nothing connects them yet, since we make the
//! edges when the graph is built.

use crate::poll::graph::Reserved;
use crate::poll::traits::Upstream;
use crate::thread::ThreadId;
use core::num::NonZeroUsize;

/// The parents, and the node they will wake.
pub struct Input<'params, MessageType, ThreadIdType: ThreadId> {
    pub parents:
        Vec<Box<dyn Upstream<'params, Message = MessageType, ThreadId = ThreadIdType> + 'params>>,
    pub reserved: Reserved<ThreadIdType>,
    /// Messages each parent's edge holds; `None` is unbounded.
    pub bound: Option<NonZeroUsize>,
}
