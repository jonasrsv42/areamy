//! [Biunion], the poll node that runs a [BiunionRoutine](crate::poll::BiunionRoutine), from
//! [`Thread::biunion`](crate::poll::Thread::biunion).
//!
//! Its three kinds, left and right input then output, say how each end is wired. Wiring an end
//! changes its kind, in any order:
//!
//! - `.at(Left).input()`: the left input is Sync
//! - `up.via(node.at(Left))`: the left input is Async, and the biunion owns `up`
//! - `.output()`: the output is Sync
//!
//! Both input nodes are reserved at mint, so nodes mint in any order and a node never added
//! leaves its slots empty at build.

use super::builder::Options;
use super::types::{BiunionConstraint, Types};
use crate::edge::fanout::Fanout;
use crate::error::Error;
use crate::graph::{self, Add, Edge, Get, In, Out, Outputs};
use crate::message::Message;
use crate::node::biunion::{self, Inputs};
use crate::node::poll::factory::{IntoRoutineFactory, Wakers};
use crate::poll::DynSink;
use crate::poll::edge::{Deferred, InputKind, Null, OutputKind, Sync};
use crate::poll::graph::Reservations;
use crate::poll::input;
use crate::poll::thread::Thread;
use crate::thread::{ThreadId, Threaded};
use crate::wake::LocalWaker;
use core::marker::PhantomData;

pub mod build;
pub mod resolve;

/// A poll node with two inputs and one output, wired as `LeftKind`, `RightKind` and `OutKind` say.
/// See the [module docs](self) for how they change.
#[must_use = "a node does nothing until owned (`via`) or added to a thread"]
pub struct Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    pub(crate) factory: T::Factory,
    pub(crate) input: Inputs<
        LeftKind::Input<'params, Message<T::Left, T::Signal>, T::ThreadId>,
        RightKind::Input<'params, Message<T::Right, T::Signal>, T::ThreadId>,
    >,
    pub(crate) output: OutKind::Output<'params, Message<T::Out, T::Signal>>,
    pub(crate) options: Options,
    pub(crate) _phantom: PhantomData<fn() -> T>,
}

impl<'params, LeftKind, RightKind, OutKind, T> graph::Node
    for Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
}

/// In every state its owner may take, as for [Line](crate::poll::Line).
impl<'params, LeftKind, RightKind, T> Threaded
    for Biunion<'params, LeftKind, RightKind, Deferred, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
{
    type ThreadId = T::ThreadId;
}

impl<'params, LeftKind, RightKind, OutKind, T> Edge<In<biunion::Left>>
    for Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    type Message = Message<T::Left, T::Signal>;
}

impl<'params, LeftKind, RightKind, OutKind, T> Edge<In<biunion::Right>>
    for Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    type Message = Message<T::Right, T::Signal>;
}

impl<'params, LeftKind, RightKind, OutKind, T> Edge<Out>
    for Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    type Message = Message<T::Out, T::Signal>;
}

// ============================================================
// Constructor — both inputs deferred
// ============================================================

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Create a [Biunion] with no end wired, running `routine`: an async fn, or a
    /// [RoutineFactory](crate::poll::RoutineFactory).
    ///
    /// Resolve inputs and output via wiring methods:
    /// - `.at(Left).input()` / `.at(Right).input()` → Sync input
    /// - `up.via(node.at(Left))` / `up.via(node.at(Right))` → Async input
    /// - `.output()` → Sync output
    pub fn biunion<LeftType, RightType, OutType, SignalType, RoutineType, FactoryType, Marker>(
        &mut self,
        routine: RoutineType,
    ) -> Biunion<
        'params,
        Deferred,
        Deferred,
        Deferred,
        BiunionConstraint<LeftType, RightType, OutType, SignalType, ThreadIdType, FactoryType>,
    >
    where
        RoutineType:
            IntoRoutineFactory<'params, Wakers<Inputs<LocalWaker>>, Marker, Factory = FactoryType>,
        BiunionConstraint<LeftType, RightType, OutType, SignalType, ThreadIdType, FactoryType>:
            Types<'params, Factory = FactoryType, ThreadId = ThreadIdType>,
    {
        Biunion::deferred(routine.into_factory(), self.reservations())
    }
}

impl<'params, T: Types<'params>> Biunion<'params, Deferred, Deferred, Deferred, T> {
    pub(crate) fn deferred(
        factory: T::Factory,
        reservations: &mut Reservations<T::ThreadId>,
    ) -> Self {
        Self::with_options(factory, reservations, Options::default())
    }

    /// A deferred node with `options`, set before any edge exists.
    pub(crate) fn with_options(
        factory: T::Factory,
        reservations: &mut Reservations<T::ThreadId>,
        options: Options,
    ) -> Self {
        Self {
            factory,
            // Reserved at mint: a node never added leaves its slots empty at build.
            input: Inputs {
                left: reservations.reserve(),
                right: reservations.reserve(),
            },
            output: Null::new(),
            options,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// .output() — Sync
// ============================================================

impl<'params, LeftKind, RightKind, T> Biunion<'params, LeftKind, RightKind, Deferred, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
{
    /// Resolve the output to [`Sync`], which pushes into every edge `pushes` adds, so its data
    /// must be `Clone`. Data that isn't leaves by one edge: `node.via(consumer)`.
    pub fn output(self) -> Biunion<'params, LeftKind, RightKind, Sync, T>
    where
        T::Out: Clone + Send,
    {
        Biunion {
            factory: self.factory,
            input: self.input,
            output: Fanout::new(),
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// Get<_, Left/Right> — Sync inputs with multiplicity
// ============================================================

impl<'params, ConnectionType, RightKind, OutKind, T> Get<ConnectionType, biunion::Left>
    for Biunion<'params, Sync, RightKind, OutKind, T>
where
    ConnectionType: ?Sized,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
    input::sync::Receiver<<Self as Edge<In<biunion::Left>>>::Message>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input.left.edge)
    }
}

impl<'params, ConnectionType, LeftKind, OutKind, T> Get<ConnectionType, biunion::Right>
    for Biunion<'params, LeftKind, Sync, OutKind, T>
where
    ConnectionType: ?Sized,
    LeftKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
    input::sync::Receiver<<Self as Edge<In<biunion::Right>>>::Message>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input.right.edge)
    }
}

// ============================================================
// Add<DynSink> — Sync output
// ============================================================

impl<'params, LeftKind, RightKind, T> Add<<Self as Outputs>::Sink>
    for Biunion<'params, LeftKind, RightKind, Sync, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    fn add(&mut self, connection: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.output.add(connection);
        Ok(())
    }
}

impl<'params, LeftKind, RightKind, T> Outputs for Biunion<'params, LeftKind, RightKind, Sync, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    type Sink = DynSink<'params, Self::Message>;
}
