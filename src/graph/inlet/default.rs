use crate::graph::Inlet;

impl<T: Inlet> Inlet for Vec<T> {
    type Message = T::Message;
}
