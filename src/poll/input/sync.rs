//! Input from other threads. A push wakes the node.

pub use crate::edge::waking::{Receiver, Sender};
use crate::poll::graph::Reserved;
use crate::thread::ThreadId;

/// The edge, and the node it wakes.
pub struct Input<MessageType, ThreadIdType: ThreadId> {
    pub edge: Receiver<MessageType>,
    pub reserved: Reserved<ThreadIdType>,
}
