use crate::error::Error;
use crate::graph::Outlet;

mod default;

/// [`Pushable`] is an [Outlet] that waits for room if it has to, so a push may block.
pub trait Pushable: Outlet {
    /// Fails if the connection is closed, also when it closes while we are waiting for room.
    fn push(&mut self, msg: Self::Message) -> Result<(), Error>;
}
