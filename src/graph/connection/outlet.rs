use crate::graph;
use crate::graph::marker::Connection;

mod default;
mod pushable;
mod try_pushable;

pub use pushable::Pushable;
pub use try_pushable::{TryPush, TryPushable};

/// An [`Outlet`] is a data [Connection] in our graph, it is used for dataflow.
/// The associated [Outlet::Message] is the [graph::Message] that can be pushed through this
/// [Connection], usually a [crate::message::Message<DataType, SignalType>]. How a push behaves
/// is up to [TryPushable] and [Pushable].
///
/// An upstream holds an [Outlet] into its downstream's input and pushes into it when worked.
/// A node's [graph::Edge] states which message leaves it at an end; the [Outlet] is the handle
/// that message is pushed through.
///
/// <div class="warning"> Nodes should never implement [Outlet] as it
/// easily leads to circular references and memory leaks </div>
///
/// Instead nodes hold a reference to something that is an [Outlet] such as a
/// [crate::edge::sync::Sender].
pub trait Outlet: Connection {
    /// The [graph::Message] pushed through this [Outlet]
    type Message: graph::Message;
}
