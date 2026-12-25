use crate::signal::Origin;

/// [`Message`] is what travels through a connection in our graph. All we need to know about it here
/// is the type of its data and the type of its signal.
pub trait Message {
    type Data;

    type Signal: Origin;
}

impl<DataType, SignalType: Origin> Message for crate::message::Message<DataType, SignalType> {
    type Data = DataType;
    type Signal = SignalType;
}
