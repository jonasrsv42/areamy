//! What a poll [`Biunion`](super::node::Biunion) is built from besides its kinds.
//!
//! The kinds stay direct parameters of the node: impls pick by them.
//! The rest ride along unchanged through every transition, so they are one parameter.

use crate::biunion::Inputs;
use crate::node::biunion::poll::routine::BiunionRoutine;
use crate::node::poll::factory::{RoutineFactory, Wakers};
use crate::signal::Origin;
use crate::thread::ThreadId;
use crate::wake::LocalWaker;
use core::marker::PhantomData;

/// A poll biunion's data, signal, thread and routine factory. Bounds every build needs live here.
pub trait Types<'params>: 'params {
    type Left;
    type Right;
    type Out;
    type Signal: Origin + Clone + Send + core::marker::Sync;
    type ThreadId: ThreadId;
    type Factory: RoutineFactory<
            'params,
            Wakers<Inputs<LocalWaker>>,
            Routine: BiunionRoutine<Self::Left, Self::Right, Self::Out>,
        >;
}

/// [Types] from its parts, so `thread.biunion(factory)` infers them.
pub struct BiunionConstraint<LeftType, RightType, OutType, Signal, ThreadIdType, Factory>(
    PhantomData<fn() -> (LeftType, RightType, OutType, Signal, ThreadIdType, Factory)>,
);

impl<'params, LeftType, RightType, OutType, Signal, ThreadIdType, Factory> Types<'params>
    for BiunionConstraint<LeftType, RightType, OutType, Signal, ThreadIdType, Factory>
where
    LeftType: 'params,
    RightType: 'params,
    OutType: 'params,
    Signal: Origin + Clone + Send + core::marker::Sync + 'params,
    ThreadIdType: ThreadId,
    Factory: RoutineFactory<'params, Wakers<Inputs<LocalWaker>>>,
    Factory::Routine: BiunionRoutine<LeftType, RightType, OutType>,
{
    type Left = LeftType;
    type Right = RightType;
    type Out = OutType;
    type Signal = Signal;
    type ThreadId = ThreadIdType;
    type Factory = Factory;
}
