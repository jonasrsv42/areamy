pub mod pull;
pub mod work;

use crate::error::Error;
use crate::graph;
use crate::thread::Threaded;

/// Trait for reading data from a graph segment.
///
/// [`Reader`] provides the interface for consuming data from graph nodes.
/// Concrete implementations like `work::Reader` and `pull::Reader` provide
/// specific behaviors for different graph types.
pub trait Reader: Threaded {
    type Message: graph::Message + Send + Sync;

    /// [`Reader::read`] will [Reader::poll] and if there's no result it will schedule work until
    /// there is.
    fn read(&mut self) -> Result<Self::Message, Error>;

    /// [`Reader::poll`] will return the first result in a queue, otherwise None if it's empty.
    fn poll(&mut self) -> Result<Option<Self::Message>, Error>;
}
