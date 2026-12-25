use crate::poll::graph::NodeId;
use core::task::Waker;

/// Who a timer wakes.
///
/// Most futures are polled with the waker of the node, and then the id is all we need. But a
/// combinator like `FuturesUnordered` gives every branch a waker of its own and only polls the
/// branches it saw woken, so there we have to keep the waker.
pub(crate) enum Target {
    Node(NodeId),
    Branch(Waker),
}
