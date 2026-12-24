//! What a poll biunion builder carries besides its edge kinds.
//!
//! The edge kinds stay direct parameters of [`Node`](super::node::Node): impls pick by them.
//! The rest ride along unchanged through every transition, so they are one parameter.

use crate::node::biunion::poll::factory::BiunionRoutineFactory;
use crate::node::biunion::poll::routine::BiunionRoutine;
use crate::signal::Origin;
use crate::thread::ThreadId;
use core::marker::PhantomData;

/// A poll biunion's data, signal, thread and routine factory. Bounds every build needs live here.
pub trait Types<'params>: 'params {
    type Left: 'params;
    type Right: 'params;
    type Out: 'params;
    type Signal: Origin + Clone + Send + core::marker::Sync + 'params;
    type ThreadId: ThreadId;
    type Factory: BiunionRoutineFactory<'params, Routine: BiunionRoutine<Self::Left, Self::Right, Self::Out>>;
}

/// [Types] from its parts, so `thread.biunion(factory)` infers them.
pub struct PollBiunion<Left, Right, OutType, Signal, ThreadIdType, Factory>(
    PhantomData<fn() -> (Left, Right, OutType, Signal, ThreadIdType, Factory)>,
);

impl<'params, Left, Right, OutType, Signal, ThreadIdType, Factory> Types<'params>
    for PollBiunion<Left, Right, OutType, Signal, ThreadIdType, Factory>
where
    Left: 'params,
    Right: 'params,
    OutType: 'params,
    Signal: Origin + Clone + Send + core::marker::Sync + 'params,
    ThreadIdType: ThreadId,
    Factory: BiunionRoutineFactory<'params>,
    Factory::Routine: BiunionRoutine<Left, Right, OutType>,
{
    type Left = Left;
    type Right = Right;
    type Out = OutType;
    type Signal = Signal;
    type ThreadId = ThreadIdType;
    type Factory = Factory;
}
