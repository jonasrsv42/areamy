//! What runs between nodes at run time, and what it can do, such as [Pushable]. Nothing here names
//! a [Multiplicity].

mod box_as;
mod closeable;
mod inlet;
mod outlet;
mod schedule;

pub use box_as::BoxAs;
pub use closeable::Closeable;
pub use inlet::{Inlet, Receivable};
pub use outlet::{Outlet, Pushable, TryPush, TryPushable};
pub use schedule::Schedule;
