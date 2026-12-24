use crate::graph;

mod default;
mod receivable;

pub use receivable::Receivable;

/// An [`Inlet`] is a data connection a node receives from, the counterpart of
/// [crate::graph::Outlet]. The associated [Inlet::Message] is the [graph::Message] it yields,
/// usually a [crate::message::Message<DataType, SignalType>]. How a receive behaves is up to
/// [Receivable].
pub trait Inlet {
    /// The [graph::Message] this [Inlet] yields
    type Message: graph::Message;
}
