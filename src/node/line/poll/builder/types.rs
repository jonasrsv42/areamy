//! What a poll line builder carries besides its edge kinds.
//!
//! The edge kinds stay direct parameters of [`Node`](super::node::Node): impls pick by them.
//! The rest ride along unchanged through every transition, so they are one parameter.

use crate::node::line::poll::factory::LineRoutineFactory;
use crate::node::line::poll::routine::LineRoutine;
use crate::signal::Origin;
use crate::thread::ThreadId;
use core::marker::PhantomData;

/// A poll line's data, signal, thread and routine factory. Bounds every build needs live here.
pub trait Types<'params>: 'params {
    type In: 'params;
    type Out: 'params;
    type Signal: Origin + Clone + Send + core::marker::Sync + 'params;
    type ThreadId: ThreadId;
    type Factory: LineRoutineFactory<'params, Routine: LineRoutine<Self::In, Self::Out>>;
}

/// [Types] from its parts, so `thread.line(factory)` infers them.
pub struct PollLine<InType, OutType, Signal, ThreadIdType, Factory>(
    PhantomData<fn() -> (InType, OutType, Signal, ThreadIdType, Factory)>,
);

impl<'params, InType, OutType, Signal, ThreadIdType, Factory> Types<'params>
    for PollLine<InType, OutType, Signal, ThreadIdType, Factory>
where
    InType: 'params,
    OutType: 'params,
    Signal: Origin + Clone + Send + core::marker::Sync + 'params,
    ThreadIdType: ThreadId,
    Factory: LineRoutineFactory<'params>,
    Factory::Routine: LineRoutine<InType, OutType>,
{
    type In = InType;
    type Out = OutType;
    type Signal = Signal;
    type ThreadId = ThreadIdType;
    type Factory = Factory;
}
