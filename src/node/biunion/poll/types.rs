//! The kinds of a [`Biunion`](super::node::Biunion) change as it gets connected, but all its other
//! types stay the same. So we keep the kinds as generics of their own and put the rest into one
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

/// Never created, it only carries the types of a biunion. They are plain generics so that the
/// compiler can infer them, which it can't do through [Types].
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
