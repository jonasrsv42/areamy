//! An input resolved at build time: the node's input slot and what its Input phase reads.

use crate::error::Error;
use crate::graph::{self, Receivable};
use crate::poll::edge::{self, Async, InputKind, Sync};
use crate::poll::graph::{Graph, Slot};
use crate::poll::input::sync;
use crate::thread::ThreadId;

/// One input ready to assemble: the slot its Input phase fills, and the edge(s) it reads.
pub(crate) struct Ready<TargetType, ThreadIdType: ThreadId> {
    pub slot: Slot<ThreadIdType>,
    pub target: TargetType,
}

/// The kind of an input that is wired: its node can be built.
#[diagnostic::on_unimplemented(
    message = "a poll node's input is not wired",
    label = "has an input that is not wired",
    note = "wire each input, e.g. `.input()` to take pushes or `up.via(node)` to own a parent; name one of several with `at`: `node.at(Multiplicity)`"
)]
pub(crate) trait Wired: InputKind {
    /// What the Input phase reads.
    type Target<'params, MessageType: graph::Message + 'params>: Receivable<Message = MessageType>
        + 'params;

    /// Claims the input's slot in `graph`, and adds what feeds it there.
    fn ready<'params, MessageType, ThreadIdType>(
        input: Self::Input<'params, MessageType, ThreadIdType>,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<Ready<Self::Target<'params, MessageType>, ThreadIdType>, Error>
    where
        MessageType: graph::Message + 'params,
        ThreadIdType: ThreadId;
}

/// The cross-thread edge, read in the node reserved at mint.
impl Wired for Sync {
    type Target<'params, MessageType: graph::Message + 'params> = sync::Receiver<MessageType>;

    fn ready<'params, MessageType, ThreadIdType>(
        input: Self::Input<'params, MessageType, ThreadIdType>,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<Ready<Self::Target<'params, MessageType>, ThreadIdType>, Error>
    where
        MessageType: graph::Message + 'params,
        ThreadIdType: ThreadId,
    {
        Ok(Ready {
            slot: graph.claim(input.reserved),
            target: input.edge,
        })
    }
}

/// Builds each parent into the graph, feeding a same-thread edge that wakes the reserved node.
impl Wired for Async {
    type Target<'params, MessageType: graph::Message + 'params> = Vec<edge::Receiver<MessageType>>;

    fn ready<'params, MessageType, ThreadIdType>(
        input: Self::Input<'params, MessageType, ThreadIdType>,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<Ready<Self::Target<'params, MessageType>, ThreadIdType>, Error>
    where
        MessageType: graph::Message + 'params,
        ThreadIdType: ThreadId,
    {
        let slot = graph.claim(input.reserved);
        let mut edges = Vec::new();
        for parent in input.parents {
            let (sender, receiver) = edge::channel(slot.cx().wake.local.clone(), input.bound);
            parent.build(sender, graph)?;
            edges.push(receiver);
        }
        Ok(Ready {
            slot,
            target: edges,
        })
    }
}
