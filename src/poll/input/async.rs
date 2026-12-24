//! Input bundle for an async poll node whose parents are other
//! async nodes on the same thread.
//!
//! [`Input`] holds the [`Upstream`] configs for the node. Parents
//! are built into same-thread [`poll`](crate::poll::edge::poll) edges
//! during [`GraphBuilder::build`](crate::poll::graph::GraphBuilder::build);
//! data flows at runtime through those edges, not through this struct.

use crate::poll::graph::Reserved;
use crate::poll::traits::Upstream;
use crate::thread::ThreadId;
use core::num::NonZeroUsize;

/// Parent [`Upstream`] configs, paired with the node their edges wake, reserved at mint.
pub struct Input<'params, MessageType, ThreadIdType: ThreadId> {
    pub parents:
        Vec<Box<dyn Upstream<'params, Message = MessageType, ThreadId = ThreadIdType> + 'params>>,
    pub reserved: Reserved<ThreadIdType>,
    /// Messages each parent's edge holds; `None` is unbounded.
    pub bound: Option<NonZeroUsize>,
}
