//! What runs between nodes at run time, and what it can do, such as [Pushable]. Nothing here names
//! a side.

use alloc::sync::Arc;

mod box_as;
mod closeable;
mod inlet;
mod outlet;
mod schedule;
mod sink;

pub use box_as::BoxAs;
pub use closeable::Closeable;
pub use inlet::{Inlet, Receivable};
pub use outlet::{Outlet, Pushable, TryPush, TryPushable};
pub use schedule::Schedule;
pub use sink::Sink;

/// [`Connection`] is the base marker indicating that something can form an edge in our graph.
pub trait Connection {}

impl<ConnectionType: Connection + ?Sized> Connection for Arc<ConnectionType> {}
impl<ConnectionType: Connection + ?Sized> Connection for Box<ConnectionType> {}
impl<ConnectionType: Connection> Connection for Vec<ConnectionType> {}
