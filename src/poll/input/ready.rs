//! An input resolved at build time: the node's input slot and what its Input phase reads.

use super::r#async;
use super::sync;
use crate::error::Error;
use crate::graph;
use crate::poll::edge::{self, Receiver};
use crate::poll::graph::{Graph, Slot};
use crate::thread::ThreadId;

/// One input ready to assemble: the slot its Input phase fills, and the edge(s) it reads.
pub(crate) struct Ready<TargetType, ThreadIdType: ThreadId> {
    pub slot: Slot<ThreadIdType>,
    pub target: TargetType,
}

impl<MessageType, ThreadIdType: ThreadId> sync::Input<MessageType, ThreadIdType> {
    /// The cross-thread edge, read in the node reserved at mint.
    pub(crate) fn ready(
        self,
        graph: &Graph<'_, ThreadIdType>,
    ) -> Ready<sync::Receiver<MessageType>, ThreadIdType> {
        Ready {
            slot: graph.claim(self.reserved),
            target: self.edge,
        }
    }
}

impl<'params, MessageType, ThreadIdType> r#async::Input<'params, MessageType, ThreadIdType>
where
    MessageType: graph::Message + 'params,
    ThreadIdType: ThreadId,
{
    /// Build each parent into `graph`, feeding a same-thread edge that wakes the reserved node.
    pub(crate) fn ready(
        self,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<Ready<Vec<Receiver<MessageType>>, ThreadIdType>, Error> {
        let slot = graph.claim(self.reserved);
        let mut edges = Vec::new();
        for parent in self.parents {
            let (sender, receiver) = edge::channel(slot.cx().wake.local.clone(), self.bound);
            parent.build(sender, graph)?;
            edges.push(receiver);
        }
        Ok(Ready {
            slot,
            target: edges,
        })
    }
}
