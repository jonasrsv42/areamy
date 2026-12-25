//! [Message] is the core struct that travels through our graph.

use crate::signal::{Origin, Trackable};
use core::fmt::Debug;

/// [`Message`] is what travels through our graph. Data is what the nodes work on, and signals
/// follow along in the same queues, so a signal stays behind the data that was pushed before it.
#[derive(Debug, PartialEq)]
pub enum Message<DataType, SignalType = Trackable<&'static str>>
where
    SignalType: Origin,
{
    /// What our routines work on.
    Data(DataType),
    /// Asks the nodes to output what they have accumulated and start fresh, as if the stream ended
    /// here.
    ///
    /// Flush before closing, otherwise we may lose what a routine was still holding on to.
    ///
    /// It may not reach every node. A [`pushes`](crate::Pushes) connection drops a signal that
    /// doesn't come right after data.
    Flush(SignalType),
    /// A bookmark in the stream. Routines never see it, but what they have ready goes out before
    /// it.
    ///
    /// A routine may still be working on earlier data when the marker passes. If we need everything
    /// out then use [Message::Flush].
    Marker(SignalType),
}

impl<DataType, SignalType> Clone for Message<DataType, SignalType>
where
    DataType: Clone,
    SignalType: Origin + Clone,
{
    fn clone(&self) -> Self {
        match self {
            Message::Data(data) => Message::Data(data.clone()),
            Message::Flush(signal) => Message::Flush(signal.clone()),
            Message::Marker(signal) => Message::Marker(signal.clone()),
        }
    }
}

impl<DataType, SignalType> Message<DataType, SignalType>
where
    SignalType: Origin,
{
    /// Keeps the data and drops the signals.
    pub fn data_from_iter<I>(messages: I) -> Vec<DataType>
    where
        I: Iterator<Item = Message<DataType, SignalType>>,
    {
        let mut a: Vec<DataType> = Vec::new();
        for item in messages {
            if let Message::Data(data) = item {
                a.push(data)
            };
        }
        a
    }
}

impl<DataType, SignalType> Message<DataType, SignalType>
where
    SignalType: Origin,
{
    /// The data, or [None] if this is a signal.
    pub fn data(self) -> Option<DataType> {
        match self {
            Message::Data(data) => Some(data),
            Message::Flush(_) => None,
            Message::Marker(_) => None,
        }
    }

    /// [Message::as_data] is [Message::data] without consuming the [Message].
    pub fn as_data(&self) -> Option<&DataType> {
        match self {
            Message::Data(data) => Some(data),
            Message::Flush(_) => None,
            Message::Marker(_) => None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn message_datas_from_iter() {
        let iter: Vec<Message<i32, Trackable<&'static str>>> = vec![
            Message::Data(1),
            Message::Data(2),
            Message::Flush("3".into()),
            Message::Marker("1".into()),
            Message::Data(5),
        ];
        assert_eq!(Message::data_from_iter(iter.into_iter()), vec![1, 2, 5]);
    }

    #[test]
    fn data_from_message() {
        assert!(matches!(
            Message::<i32, Trackable<&'static str>>::Data(5).data(),
            Some(5)
        ));
        assert!(
            Message::<i32, Trackable<&'static str>>::Flush("5".into())
                .data()
                .is_none()
        );
        assert!(
            Message::<i32, Trackable<&'static str>>::Marker("5".into())
                .data()
                .is_none()
        );
    }

    #[test]
    fn as_data_peeks_without_consuming() {
        let data = Message::<i32, Trackable<&'static str>>::Data(5);
        assert_eq!(data.as_data(), Some(&5));
        assert_eq!(data, Message::Data(5));

        let flush = Message::<i32, Trackable<&'static str>>::Flush("f".into());
        assert_eq!(flush.as_data(), None);
        assert_eq!(flush, Message::Flush("f".into()));

        let marker = Message::<i32, Trackable<&'static str>>::Marker("m".into());
        assert_eq!(marker.as_data(), None);
    }
}
