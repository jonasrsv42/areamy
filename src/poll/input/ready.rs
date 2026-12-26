use crate::error::Error;
use crate::graph::{self, Receivable};
use crate::poll::edge::{self, Async, InputKind, Sync};
use crate::poll::graph::{Graph, Slot};
use crate::poll::input::sync;
use crate::thread::ThreadId;

/// An input ready to run. We know where its node goes and what it reads.
pub(crate) struct Ready<TargetType, ThreadIdType: ThreadId> {
    pub slot: Slot<ThreadIdType>,
    pub target: TargetType,
}

/// Marks an input as connected. A node only builds if all of its inputs are.
#[diagnostic::on_unimplemented(
    message = "a poll node's input is not connected",
    label = "has an input that is not connected",
    note = "connect each input, e.g. `.input()` to take pushes or `up.via(node)` to own a parent; name one of several with `at`: `node.at(Multiplicity)`"
)]
pub(crate) trait Connected: InputKind {
    /// What the node reads from once it runs.
    type Target<'params, MessageType: graph::Message + 'params>: Receivable<Message = MessageType>
        + 'params;

    /// Takes the place that was reserved for the node in `graph`, and builds what feeds it.
    fn ready<'params, MessageType, ThreadIdType>(
        input: Self::Input<'params, MessageType, ThreadIdType>,
        graph: &mut Graph<'params, ThreadIdType>,
    ) -> Result<Ready<Self::Target<'params, MessageType>, ThreadIdType>, Error>
    where
        MessageType: graph::Message + 'params,
        ThreadIdType: ThreadId;
}

/// This is already an edge, so there is nothing to build.
impl Connected for Sync {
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

/// Building a node builds the nodes it owns too, each with an edge that wakes it.
impl Connected for Async {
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
