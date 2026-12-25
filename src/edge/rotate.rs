use crate::error::Error;
use crate::graph::{Closeable, Outlet, Schedule};

/// How far a message got through an output.
#[must_use = "a suspended output must be resumed before anything new is pushed"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rotation {
    /// Every edge took the message.
    Complete,
    /// The edge at this index was full. We hold on to the message until a retry delivers it.
    Suspended(usize),
}

impl Rotation {
    pub fn is_suspended(self) -> bool {
        matches!(self, Rotation::Suspended(_))
    }
}

/// The output of a node, delivered without ever blocking.
///
/// When an edge is full we hold on to the message and take no new one until a [Rotate::retry] has
/// delivered it, so that messages can't overtake each other.
pub trait Rotate: Outlet + Schedule + Closeable {
    /// The edge holding a message, if any.
    fn suspended(&self) -> Option<usize>;
    /// Deliver the held message; `Complete` once nothing is held.
    fn retry(&mut self) -> Result<Rotation, Error>;
    /// Deliver a new message. An error while one is held.
    fn rotate(&mut self, message: Self::Message) -> Result<Rotation, Error>;
}
