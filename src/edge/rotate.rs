use crate::error::Error;
use crate::graph::{Closeable, Outlet, Schedule};

/// How far a message got through an output.
#[must_use = "a suspended output must be resumed before anything new is pushed"]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rotation {
    /// Every edge took the message.
    Complete,
    /// The edge at this index was full. The message is held until a retry delivers it.
    Suspended(usize),
}

impl Rotation {
    pub fn is_suspended(self) -> bool {
        matches!(self, Rotation::Suspended(_))
    }
}

/// The output of a node, delivered without ever blocking.
///
/// When an edge is full the message is held, and no new one is taken until a [Rotate::retry] has
/// delivered it. That way messages can't overtake each other.
pub trait Rotate: Outlet + Schedule + Closeable {
    /// The edge that refused the held message, if there is one.
    fn suspended(&self) -> Option<usize>;
    /// Try again to deliver the held message. If there is none this is `Complete` too.
    fn retry(&mut self) -> Result<Rotation, Error>;
    /// Deliver a new message. It is an error to call this while one is held.
    fn rotate(&mut self, message: Self::Message) -> Result<Rotation, Error>;
}
