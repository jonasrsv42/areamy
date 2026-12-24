//! Input bundle for an async poll node whose parents are other
//! async nodes on the same thread.
//!
//! [`Input`] holds the [`Upstream`] configs for the node. Parents
//! are built into same-thread [`poll`](crate::poll::edge::poll) edges
//! during [`GraphBuilder::build`](crate::poll::graph::GraphBuilder::build);
//! data flows at runtime through those edges, not through this struct.

use crate::poll::traits::Upstream;
use crate::thread::ThreadId;

/// Bundles parent [`Upstream`] configs for an async-input poll node.
pub struct Input<'params, MessageType, ThreadIdType: ThreadId> {
    pub parents:
        Vec<Box<dyn Upstream<'params, Message = MessageType, ThreadId = ThreadIdType> + 'params>>,
}
