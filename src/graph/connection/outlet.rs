use crate::graph;

mod default;
mod pushable;
mod try_pushable;

pub use pushable::Pushable;
pub use try_pushable::{TryPush, TryPushable};

/// An [`Outlet`] is a data connection in our graph, it is used for dataflow. An upstream holds one
/// that leads into the input of its downstream. How a push behaves is up to [TryPushable] and
/// [Pushable].
///
/// <div class="warning"> Nodes should never implement [Outlet] as it
/// easily leads to circular references and memory leaks </div>
///
/// Instead nodes hold a reference to something that is an [Outlet] such as a
/// [crate::edge::sync::Sender].
pub trait Outlet {
    type Message: graph::Message;
}
