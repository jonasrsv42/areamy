//! Work graphs. A node runs when the node downstream of it needs data, so scheduling is a walk up
//! the call stack towards the input.
//!
//! A call stack waits in one node at a time. While a node blocks on an empty input the other
//! upstreams of the same owner don't run, even if they have data. If that hurts, let the sources
//! run on other threads and push into one input, or into the two inputs of a [Biunion], which waits
//! for both. Or use [crate::poll].
//!
//! An upstream that only gets its data from another upstream of the same owner isn't supported,
//! since it blocks waiting for a node that can't run until it returns.
//!
//! A [Biunion] takes from its left input first, so a left that never runs empty starves the right.
//!
//! # Bounded inputs
//!
//! Bound an input when its producers are on other threads. They block when it is full, but this
//! thread keeps running and makes room. The node's own [crate::Via] upstreams are fine too, since
//! they yield and get another turn once there is room. Any other producer on the same thread can
//! end up waiting forever for room that only its own call stack can make. This includes a node
//! further down that pushes back into an earlier input.
//!
//! Between two threads, bound one direction only. If both are bounded each can block on the other.
//!
//! With the `trace` feature such a deadlock shows up as a "blocked" without an "unblocked". It can
//! also be a producer that others keep getting ahead of.

pub(crate) mod multiedge;
mod pulled;
mod schedule;
mod sink;
mod stream;
mod via;
mod work_each;
mod workable;

pub use pulled::Pulled;
pub use schedule::Schedules;
pub use sink::{DynSink, Sink};
pub use stream::{Streams, ThreadStream, ThreadStreamHandle};
pub use via::Upstream;
pub(crate) use work_each::work_each;
pub use workable::Workable;

pub use crate::node::bifurcation::work::{Bifurcation, BifurcationBuilder, BifurcationConstraint};
pub use crate::node::biunion::work::{Biunion, BiunionBuilder, BiunionConstraint};
pub use crate::node::line::work::{Line, LineBuilder, LineConstraint};

/// All the types of a [Line] in one trait, for writing functions over any line.
///
/// ```
/// use areamy::work;
///
/// fn inspect<T: work::line::Types>(line: &work::Line<'_, T>) {}
/// ```
pub mod line {
    pub use crate::node::line::work::Types;
}

/// All the types of a [Biunion] in one trait, for writing functions over any biunion.
pub mod biunion {
    pub use crate::node::biunion::work::Types;
}

/// All the types of a [Bifurcation] in one trait, for writing functions over any bifurcation.
pub mod bifurcation {
    pub use crate::node::bifurcation::work::Types;
}
pub use crate::reader::work::{Reader, Reads, Tees, tee};
pub use crate::writer::work::{Expects, Writer, Writes};
