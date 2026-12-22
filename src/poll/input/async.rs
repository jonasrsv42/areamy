//! Input bundle for an async poll node whose parents are other
//! async nodes on the same thread.
//!
//! [`Input`] holds the [`AsyncParent`] configs for the node. Parents
//! are built into same-thread [`poll`](crate::poll::edge::poll) edges
//! during [`GraphBuilder::build`](crate::poll::graph::GraphBuilder::build);
//! data flows at runtime through those edges, not through this struct.

use crate::message::Message;
use crate::poll::traits::AsyncParent;
use crate::signal::Origin;
use crate::thread::ThreadId;

/// Bundles parent [`AsyncParent`] configs for an async-input poll node.
pub struct Input<'params, InType, SignalType: Origin, ThreadIdType: ThreadId> {
    pub parents: Vec<
        Box<
            dyn AsyncParent<
                    'params,
                    Message = Message<InType, SignalType>,
                    ThreadIdType = ThreadIdType,
                > + 'params,
        >,
    >,
}
