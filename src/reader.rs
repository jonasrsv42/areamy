pub mod pull;
pub mod work;

use crate::error::Error;
use crate::graph;

/// Trait for reading data from a graph segment.
///
/// [`Reader`] provides the interface for consuming data from graph nodes.
/// Concrete implementations like `work::Reader` and `pull::Reader` provide
/// specific behaviors for different graph types.
pub trait Reader {
    type Message: graph::Message + Send;

    /// Returns the next message, doing what it takes to get one, e.g. working or pulling the node
    /// it owns, or blocking until another pushes.
    fn read(&mut self) -> Result<Self::Message, Error>;

    /// Returns the next message if the reader already holds it, without work or waiting. A reader
    /// that buffers nothing, such as [pull::Reader], always returns `None`.
    fn poll(&mut self) -> Result<Option<Self::Message>, Error>;
}
