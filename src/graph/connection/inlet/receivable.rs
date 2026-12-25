use crate::error::Error;
use crate::graph::Inlet;

mod default;

/// [`Receivable`] is a non-blocking [Inlet]. If there is no data we get [None] right away.
///
/// In [`crate::poll::Pollable`] graphs we do not couple edges with scheduling, so any non-awaitable
/// edge is [`Receivable`].
pub trait Receivable: Inlet {
    /// [None] means that there is no data yet but more may come. Once it is both closed and empty
    /// we get [Closed](crate::error::ErrorKind::Closed).
    fn try_recv(&mut self) -> Result<Option<Self::Message>, Error>;
}
