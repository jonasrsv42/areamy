use crate::graph;

mod default;
mod receivable;

pub use receivable::Receivable;

/// An [`Inlet`] is where a node receives its data, the counterpart of [crate::graph::Outlet]. How a
/// receive behaves is up to [Receivable].
pub trait Inlet {
    type Message: graph::Message;
}
