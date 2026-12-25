/// What a work node gets when it looks for its next message.
pub(crate) enum Incoming<T> {
    Message(T),
    /// The input of the node closed, so nothing more will come.
    Closed,
}
