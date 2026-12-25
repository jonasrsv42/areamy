//! What runs between our nodes, and what we can do with it.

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
