//! Helpers shared by the work nodes.

/// What a work node's search for its next message found.
pub(crate) enum Incoming<T> {
    Message(T),
    /// The node's own input closed: nothing more will come.
    Closed,
}
