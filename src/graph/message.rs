use crate::signal::Origin;

/// [`Message`] describes what flows through a data [crate::graph::marker::Connection]: its
/// [Message::Data] and its [Message::Signal]. An [crate::graph::Outlet] or
/// [crate::graph::Inlet] names one [Message] rather than the two parts.
///
/// Code that only moves a message stays generic over it. Code that opens one names
/// [crate::message::Message], the message areamy's nodes and edges carry.
pub trait Message {
    /// What a node's routine transforms.
    type Data;

    /// What a node passes along untouched.
    type Signal: Origin;

    /// Whether this is data, as opposed to a signal.
    fn is_data(&self) -> bool;
}

impl<DataType, SignalType: Origin> Message for crate::message::Message<DataType, SignalType> {
    type Data = DataType;
    type Signal = SignalType;

    fn is_data(&self) -> bool {
        self.as_data().is_some()
    }
}

#[cfg(test)]
mod tests {
    use crate::graph;
    use crate::message::Message;
    use crate::signal::Trackable;

    #[test]
    fn only_data_is_data() {
        type M = Message<u8, Trackable<&'static str>>;
        assert!(graph::Message::is_data(&M::Data(1)));
        assert!(!graph::Message::is_data(&M::Flush(Trackable::new("a"))));
        assert!(!graph::Message::is_data(&M::Marker(Trackable::new("a"))));
    }
}
