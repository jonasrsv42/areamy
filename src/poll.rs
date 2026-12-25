//! Poll graphs: event-driven nodes driven by wakers through [Pollable].
//!
//! # Wake order
//!
//! A poll thread polls its woken nodes in batches, newest wake first: a batch is every node woken
//! since the previous batch began, and wakes before a node's poll coalesce into it. A wake after
//! its node's poll, `local` or `sync` alike, joins the next batch. Expired timers are pushed as each
//! batch begins: one whose node isn't already queued leads it.
//!
//! A wake polls only its own node, at any graph size; a poll still means "may have work": a wake
//! that lands while its node is being polled polls it once more.
//!
//! # Routines
//!
//! A node takes its routine in one of two ways, whatever its inputs and outputs:
//!
//! - An async fn from the node's input to its output, such as
//!   `async fn(Receiver<In>, Sender<Out>) -> Result<(), Error>`. Several inputs are one parameter,
//!   the node's bundle, e.g. a biunion's `Inputs<Receiver<L>, Receiver<R>>`, and so are several
//!   outputs. See [future].
//! - A [RoutineFactory], for all else: an async fn with options,
//!   `FutureRoutine::factory(run).bounded(n)`; a closure that moves a capture into its future, for
//!   one segment, [`once::factory(run)`](future::once::factory); or a closure from the node's
//!   [Wakers] to a routine written by hand.

mod budget;
mod builder;
pub mod context;
pub mod edge;
pub mod future;
pub mod graph;
pub mod input;
pub(crate) mod limit;
mod phase;
mod pollable;
pub mod race;
pub(crate) mod scheduler;
pub(crate) mod sink;
pub mod sleep;
pub mod thread;
pub mod timer;
pub mod traits;
pub mod try_join;

pub use budget::{BUDGET, Budget};
pub use builder::Builder;
pub use context::Context;
pub use edge::{Async, Deferred, Direct, InputKind, Null, OutputKind, Sync};
pub use future::FutureRoutine;
pub use graph::{Graph, GraphBuilder, Reserved, Slot};
pub use phase::Phase;
pub use pollable::Pollable;
pub use race::{Either, race};
pub use sink::{DynSink, Sink};
pub use sleep::{SleepFut, sleep, sleep_until};
pub use thread::{Thread, ThreadHandle};
pub use timer::Timer;
pub use traits::Upstream;
pub use try_join::try_join;

pub use crate::node::biunion::poll::builder::BiunionBuilder;
pub use crate::node::biunion::poll::node::Biunion;
pub use crate::node::biunion::poll::routine::BiunionRoutine;
pub use crate::node::biunion::poll::types::BiunionConstraint;
pub use crate::node::line::poll::builder::LineBuilder;
pub use crate::node::line::poll::node::Line;
pub use crate::node::line::poll::routine::LineRoutine;
pub use crate::node::line::poll::types::LineConstraint;
pub use crate::node::poll::factory::{IntoRoutineFactory, RoutineFactory, Wakers};

/// What a [Line] is generic over.
///
/// ```
/// use areamy::poll;
///
/// fn name<'p, T: poll::line::Types<'p>>(
///     _line: &poll::Line<'p, poll::Deferred, poll::Deferred, T>,
/// ) -> &'static str {
///     core::any::type_name::<T::Out>()
/// }
/// ```
pub mod line {
    pub use crate::node::line::poll::types::Types;
}

/// What a [Biunion] is generic over.
pub mod biunion {
    pub use crate::node::biunion::poll::types::Types;
}
