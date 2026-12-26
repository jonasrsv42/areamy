//! Event-driven graphs. A [crate::work] node blocks its thread while it waits, but here a node with
//! nothing to do just returns and a waker brings it back. So one thread can run many nodes, each
//! waiting on something different.
//!
//! # Wake order
//!
//! A thread polls its woken nodes in batches, newest wake first, and looks at its timers between
//! batches. A node that is woken twice before its poll is only polled once. If it is woken during
//! its own poll it waits for the next batch, so a node that keeps waking itself can't starve the
//! others.
//!
//! So a poll only tells a node that it may have work. There can be nothing to do.
//!
//! # Routines
//!
//! What a node runs is usually an async fn from its input to its output, see [future]. When that
//! isn't enough we can write the routine by hand and make it from the node's [Wakers], see
//! [RoutineFactory]. To wait for a while in one, keep a boxed [sleep](fn@sleep) and poll it from the
//! routine's own `poll`, with a [std::task::Context] made from `wake.sync`. Don't poll it in the
//! constructor, since that runs before the poll thread is set up and the sleep would error.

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
pub(crate) mod timer;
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
pub use sleep::{sleep, sleep_until};
pub use thread::{Thread, ThreadHandle};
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
pub use crate::node::poll::{IntoRoutineFactory, RoutineFactory, Wakers};

/// The types a [Line] is made of, gathered in one trait. A function over lines that are connected
/// in a known way then needs a single bound, `T: line::Types<'p>`. To also take any way of
/// connecting them it needs an [InputKind] and an [OutputKind].
pub mod line {
    pub use crate::node::line::poll::types::Types;
}

/// The types a [Biunion] is made of, used in the same way as those of a [line](mod@line).
pub mod biunion {
    pub use crate::node::biunion::poll::types::Types;
}
