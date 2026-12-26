//! A poll graph is built on the thread that runs it, so its nodes need not be [Send].
//!
//! But producers on other threads want a waker before that. So a node can be [Reserved] early,
//! which gives us its waker, and get its [Slot] when the graph is built. Both carry the type of
//! their thread and are used up, so a node can't land in the wrong graph or land twice.
//!
//! This only holds with one poll thread per [ThreadId] type. Two threads that share a type have
//! graphs of the same type, and nothing checks that a slot goes back to the right one.

mod reservations;
mod slot;
#[cfg(test)]
mod tests;

pub(crate) use reservations::Reservations;
pub use slot::{Reserved, Slot};

use crate::error::Error;
use crate::fatal;
use crate::poll::scheduler::{Consumer, Local, Uninit};
use crate::poll::{Context, Pollable};
use crate::thread::ThreadId;

use alloc::vec::Vec;

/// A node's index in its thread's graph.
pub(crate) type NodeId = usize;

/// A pollable and the context it's polled with.
pub(crate) struct Placed<'params, ThreadIdType: ThreadId> {
    pub(crate) pollable: Box<dyn Pollable<ThreadId = ThreadIdType> + 'params>,
    pub(crate) cx: Context,
}

/// The nodes while the thread runs, each at its id. One that is done is `None`.
pub(crate) struct Runtime<'params, ThreadIdType: ThreadId> {
    pub(crate) nodes: Vec<Option<Placed<'params, ThreadIdType>>>,
}

/// The graph while it is being built, on the thread that will run it.
pub struct Graph<'params, ThreadIdType: ThreadId> {
    /// Makes each node's context.
    local: Local,
    /// Becomes the consumer once we know how many nodes there are.
    uninit: Uninit,
    /// One place per id, also for the reserved ones. `None` until its node is added.
    nodes: Vec<Option<Placed<'params, ThreadIdType>>>,
}

impl<'params, ThreadIdType: ThreadId> Graph<'params, ThreadIdType> {
    /// A place for a new node. It comes with the [Context] of the node before there is a node, so
    /// we can make the node with its own wakers.
    pub fn slot(&mut self) -> Slot<ThreadIdType> {
        let id = self.nodes.len();
        self.nodes.push(None);
        Slot::new(id, self.local.context(id))
    }

    /// The place of a node that was reserved earlier. The waker it was reserved with wakes it.
    pub fn claim(&self, reserved: Reserved<ThreadIdType>) -> Slot<ThreadIdType> {
        let cx = self.local.context_with(reserved.id, reserved.waker);
        Slot::new(reserved.id, cx)
    }

    /// Put `pollable` in its place. The thread will poll it with the slot's [Context].
    pub fn add(
        &mut self,
        slot: Slot<ThreadIdType>,
        pollable: impl Pollable<ThreadId = ThreadIdType> + 'params,
    ) {
        let placed = Placed {
            pollable: Box::new(pollable),
            cx: slot.cx,
        };
        // The slots of this graph are always in range, and still empty since adding uses the slot
        // up. Only a slot from another thread of the same type can miss, and there should be no
        // such thread. Print and drop it.
        let Some(place) = self.nodes.get_mut(slot.id) else {
            #[cfg(not(feature = "silent"))]
            added_past_the_graph(slot.id, self.nodes.len());
            return;
        };
        *place = Some(placed);
    }

    /// Done building. Errors if a slot was never filled.
    pub(crate) fn finish(self) -> Result<(Runtime<'params, ThreadIdType>, Consumer), Error> {
        if let Some(id) = self.nodes.iter().position(Option::is_none) {
            return Err(fatal!(
                "a node of this poll thread was never added, e.g. by `poll::Thread::add` or by a node that owns it (slot {} is empty)",
                id
            ));
        }
        let consumer = self.uninit.init(self.nodes.len());
        Ok((Runtime { nodes: self.nodes }, consumer))
    }
}

/// Out of line, so that the add itself needs no stack frame.
#[cfg(not(feature = "silent"))]
#[cold]
#[inline(never)]
fn added_past_the_graph(id: NodeId, n: usize) {
    crate::thread::isolate::isolate(|| eprintln!("added slot {id}, past the graph of {n} ids"));
}

/// Adds nodes to a [Graph]. We make it on any thread and move it to the poll thread, where it
/// builds once. That is why it must be [Send] while the nodes it adds need not be.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be added to a `{ThreadIdType}` poll thread",
    note = "a poll thread runs whole poll nodes, not a side of one; another kind of node runs its own way, e.g. a work node on a thread of its own by `stream`"
)]
pub trait GraphBuilder<'params, ThreadIdType: ThreadId>: Send + 'params {
    fn build(self: Box<Self>, graph: &mut Graph<'params, ThreadIdType>) -> Result<(), Error>;
}
