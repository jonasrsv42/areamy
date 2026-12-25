//! How a [`Biunion`](super::node::Biunion) is connected changes its type, but all its other types
//! stay the same. So how it is connected stays generic on the node, and the rest goes into one
//! `T: Types`.

use crate::biunion::Inputs;
use crate::node::biunion::poll::routine::BiunionRoutine;
use crate::node::poll::{RoutineFactory, Wakers};
use crate::signal::Origin;
use crate::thread::ThreadId;
use crate::wake::LocalWaker;
use core::marker::PhantomData;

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

/// [Types] made of plain generics, so that the compiler can infer them.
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
