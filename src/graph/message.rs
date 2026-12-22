use crate::signal::Origin;

/// A [`Message`] is what travels a data [crate::graph::marker::Connection] in our graph. It is
/// made of two parts: its [Message::Data] and its [Message::Signal].
///
/// A [crate::graph::Outlet] or [crate::graph::Inlet] names the [Message] it carries.
pub trait Message {
    /// The data part of this [Message]
    type Data;

    /// The signal part of this [Message]
    type Signal: Origin;
}

impl<DataType, SignalType: Origin> Message for crate::message::Message<DataType, SignalType> {
    type Data = DataType;
    type Signal = SignalType;
}
