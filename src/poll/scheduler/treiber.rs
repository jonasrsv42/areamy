//! A lock-free stack of woken nodes (a Treiber stack). Any thread pushes, and the poll thread takes
//! everything with one swap.
//!
//! # Wake correctness
//!
//! There are two ways to lose a wake. We push nothing because the node is already queued, but its
//! poll misses what we wrote. Or we wake just as the consumer goes to sleep. So
//!
//! - The queued state is only changed by read-modify-writes. Then the consumer's `release` acquires
//!   the writes of every claim before it, and the poll after it sees them. A claim after it finds
//!   the node idle and pushes it again. If a claim was a CAS that failed there would be nothing for
//!   `release` to acquire, and if `release` was a plain store it would acquire nothing.
//! - The consumer reads a node's link, then releases it, then polls it.
//! - The consumer parks only after a take found the stack empty.
//!
//! If any of these breaks we lose wakes.
//!
//! There is one cost we accept. If a thread is preempted between claiming a node and publishing it,
//! other wakes of that node wait for the thread to come back. On a priority scheduler that is at
//! the priority of that thread.

mod link;
mod node;
#[cfg(test)]
mod tests;

pub(super) use link::Link;

use crate::poll::graph::NodeId;
use link::AtomicLink;
use node::{Node, Nodes, State};

use core::sync::atomic::{AtomicUsize, Ordering};
use std::sync::OnceLock;

pub(super) struct TreiberStack {
    /// The id that was pushed last, with the older ones below it.
    head: AtomicLink,
    /// Empty until [Self::init], since before that we don't know how many there are.
    nodes: OnceLock<Nodes>,
    /// Settles who was first when a push races [Self::init].
    ///
    /// A push that finds no nodes is dropped, since every id is pushed after `init` anyway. But
    /// that first poll must see what the waker wrote, and a look at `nodes` that finds nothing
    /// synchronizes with nothing. So the push does an RMW here and looks again, and `init` swaps
    /// after making the nodes. If the push was first the swap acquires its writes, before any id is
    /// pushed. If the swap was first the push acquires the nodes and finds them.
    ///
    /// Only RMWs touch it, so they form one release sequence.
    early: AtomicUsize,
}

impl TreiberStack {
    pub(super) fn new() -> Self {
        Self {
            head: AtomicLink::new(Link::NONE),
            nodes: OnceLock::new(),
            early: AtomicUsize::new(0),
        }
    }

    /// Makes the nodes for ids `0..n`. Poll thread only, once.
    pub(super) fn init(&self, n: usize) {
        self.nodes.get_or_init(|| Nodes::new(n));
        // AcqRel: earlier early pushes' writes reach the first batch; later ones find the nodes.
        // See `early`.
        self.early.swap(0, Ordering::AcqRel);
    }

    /// Push `id` unless it is already queued. From any thread.
    #[inline]
    pub(super) fn push(&self, id: NodeId) {
        match self.nodes.get() {
            // Initialized: the usual path.
            Some(nodes) => self.push_onto(nodes, id),
            // Before init: the waker of a node reserved early, woken before the thread runs.
            None => self.push_early(id),
        }
    }

    /// A push that found no nodes. We drop it, unless `init` has made them by the time we look
    /// again.
    // A match, so that the case where we do nothing is spelled out.
    #[allow(clippy::single_match)]
    fn push_early(&self, id: NodeId) {
        // AcqRel: ordered against init's swap; see `early`.
        self.early.fetch_or(1, Ordering::AcqRel);
        match self.nodes.get() {
            // Init landed between `push`'s look and the RMW: push as usual.
            Some(nodes) => self.push_onto(nodes, id),
            // Still before init: dropped. Init's first batch polls every id, and sees this
            // waker's writes through `early`.
            None => {}
        }
    }

    // As above. With `silent` the last case is empty.
    #[allow(clippy::single_match)]
    #[inline]
    fn push_onto(&self, nodes: &Nodes, id: NodeId) {
        match nodes.get(id) {
            Some(node) => match node.claim() {
                // Queued: coalesced, pushing nothing; its coming poll serves this wake.
                State::Queued => {}
                // Idle: this push owns the node until it publishes it.
                State::Idle => self.publish(node, id),
            },
            // Past the graph: only a waker of another thread of this type, which breaks the one
            // thread per type contract. Printed and dropped.
            None => {
                #[cfg(not(feature = "silent"))]
                past_the_graph(id, self);
            }
        }
    }

    /// Put `node` on top. The caller has claimed it.
    #[inline]
    fn publish(&self, node: &Node, id: NodeId) {
        let mut below = self.head.load(Ordering::Relaxed);
        // CAS loop, try to commit the new node to our stack.
        loop {
            // Point at the top we saw; ours alone until published.
            node.link(below);
            // Release: the take sees the link and the waker's writes.
            match self.head.compare_exchange_weak(
                below,
                Link::of(id),
                Ordering::Release,
                Ordering::Relaxed,
            ) {
                // Published: the next take finds it.
                Ok(_) => return,
                // Another push or the take moved `head` since our read: relink to the new top and
                // retry. Lock-free: bounded by the pushes that land meanwhile, and each owns its id
                // until the consumer releases it, so about n per batch.
                Err(current) => below = current,
            }
        }
    }

    /// Take everything pushed so far, newest first. Poll thread only.
    #[inline]
    pub(super) fn take(&self) -> Link {
        // Take-all: one swap per batch, no ABA. Acquire: pairs with every push's Release.
        self.head.swap(Link::NONE, Ordering::Acquire)
    }

    /// The next id of a batch, and moves `walk` on. We release the node here, so from now on it can
    /// be queued again. Poll thread only.
    #[inline]
    pub(super) fn next(&self, walk: &mut Link) -> Option<NodeId> {
        let id = walk.index();
        match self.nodes.get().and_then(|nodes| nodes.get(id)) {
            Some(node) => {
                *walk = node.release();
                Some(id)
            }
            // The batch's end, `NONE`: links hold only published ids, so never one without a
            // node.
            None => {
                debug_assert_eq!(*walk, Link::NONE, "batch links id {id}, past the graph");
                None
            }
        }
    }
}

/// Out of line, so that the push itself needs no stack frame.
#[cfg(not(feature = "silent"))]
#[cold]
#[inline(never)]
fn past_the_graph(id: NodeId, stack: &TreiberStack) {
    let n = stack.nodes.get().map_or(0, Nodes::len);
    crate::thread::isolate::isolate(|| eprintln!("woke id {id}, past the graph of {n} ids"));
}
