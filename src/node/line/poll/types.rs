//! What a poll [`Line`](super::node::Line) is built from besides its kinds.
//!
//! The kinds stay direct parameters of the node: impls pick by them.
//! The rest ride along unchanged through every transition, so they are one parameter.

use crate::node::line::poll::routine::LineRoutine;
use crate::node::poll::factory::{RoutineFactory, Wakers};
use crate::signal::Origin;
use crate::thread::ThreadId;
use core::marker::PhantomData;

/// A poll line's data, signal, thread and routine factory. Bounds every build needs live here.
pub trait Types<'params>: 'params {
    type In;
    type Out;
    type Signal: Origin + Clone + Send + core::marker::Sync;
    type ThreadId: ThreadId;
    type Factory: RoutineFactory<'params, Wakers, Routine: LineRoutine<Self::In, Self::Out>>;
}

/// [Types] from its parts, so `thread.line(factory)` infers them.
pub struct LineConstraint<InType, OutType, Signal, ThreadIdType, Factory>(
    PhantomData<fn() -> (InType, OutType, Signal, ThreadIdType, Factory)>,
);

impl<'params, InType, OutType, Signal, ThreadIdType, Factory> Types<'params>
    for LineConstraint<InType, OutType, Signal, ThreadIdType, Factory>
where
    InType: 'params,
    OutType: 'params,
    Signal: Origin + Clone + Send + core::marker::Sync + 'params,
    ThreadIdType: ThreadId,
    Factory: RoutineFactory<'params, Wakers>,
    Factory::Routine: LineRoutine<InType, OutType>,
{
    type In = InType;
    type Out = OutType;
    type Signal = Signal;
    type ThreadId = ThreadIdType;
    type Factory = Factory;
}
