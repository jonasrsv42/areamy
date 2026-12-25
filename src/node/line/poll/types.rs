//! The kinds of a [`Line`](super::node::Line) change as it gets connected, but all its other types
//! stay the same. So we keep the kinds as generics of their own and put the rest into one
//! `T: Types`.

use crate::node::line::poll::routine::LineRoutine;
use crate::node::poll::{RoutineFactory, Wakers};
use crate::signal::Origin;
use crate::thread::ThreadId;
use core::marker::PhantomData;

pub trait Types<'params>: 'params {
    type In;
    type Out;
    type Signal: Origin + Clone + Send + core::marker::Sync;
    type ThreadId: ThreadId;
    type Factory: RoutineFactory<'params, Wakers, Routine: LineRoutine<Self::In, Self::Out>>;
}

/// Never created, it only carries the types of a line. They are plain generics so that the compiler
/// can infer them, which it can't do through [Types].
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
