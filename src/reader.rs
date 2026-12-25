pub mod pull;
pub mod work;

use crate::error::Error;
use crate::graph;

/// A [`Reader`] is the way out of a graph. It lets us read messages without caring about how the
/// graph is scheduled.
pub trait Reader {
    type Message: graph::Message + Send;

    /// [`Reader::read`] will get us the next message, working or waiting until there is one.
    fn read(&mut self) -> Result<Self::Message, Error>;

    /// [`Reader::poll`] will return a message if we already have one, otherwise None. It does no
    /// work and doesn't wait. Once the graph has closed and we have read everything it can fail
    /// with [Closed](crate::error::ErrorKind::Closed).
    fn poll(&mut self) -> Result<Option<Self::Message>, Error>;
}
