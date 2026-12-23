//! Biunion node builder with edge kind typestates.
//!
//! Created via [`poll::Thread::biunion`](crate::poll::Thread). Edge kinds
//! are resolved via typestate transitions, in any order:
//!
//! - `.input::<Left>()` / `.input::<Right>()` → Sync input
//! - `up.via(node.at::<Left>())` / `up.via(node.at::<Right>())` → Async input
//! - `.output()` → resolve output to Sync
//!
//! Both input nodes are reserved at mint, so nodes mint in any order and a node never added
//! leaves its slots empty at build.

use super::options::Options;
use super::traits::ResolveInput;
use super::types::{PollBiunion, Types};
use crate::edge::fanout::Fanout;
use crate::error::Error;
use crate::graph::marker::Connection;
use crate::graph::{self, Add, Edge, Get, Outputs};
use crate::message::Message;
use crate::node::biunion;
use crate::node::biunion::Inputs;
use crate::poll::Sink;
use crate::poll::edge::{Async, Deferred, Kind, Null, Sync};
use crate::poll::graph::Reservations;
use crate::poll::input;
use crate::poll::thread::Thread;
use crate::thread::{ThreadId, Threaded};
use core::marker::PhantomData;

/// Builder input edges grouped together.
pub struct BuilderInput<'params, LeftEdge: Kind, RightEdge: Kind, T: Types<'params>> {
    pub left: LeftEdge::Input<'params, T::Left, T::Signal, T::ThreadId>,
    pub right: RightEdge::Input<'params, T::Right, T::Signal, T::ThreadId>,
}

/// Biunion node builder.
#[must_use = "a node does nothing until owned (`via`) or added to a thread"]
pub struct Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
    pub(crate) reservation:
        Inputs<LeftEdge::Reservation<T::ThreadId>, RightEdge::Reservation<T::ThreadId>>,
    pub(crate) factory: T::Factory,
    pub(crate) input: BuilderInput<'params, LeftEdge, RightEdge, T>,
    pub(crate) output: OutEdge::Output<'params, T::Out, T::Signal>,
    pub(crate) options: Options,
    pub(crate) _phantom: PhantomData<fn() -> T>,
}

impl<'params, LeftEdge, RightEdge, OutEdge, T> Connection
    for Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
}

/// Only the states that can be owned: a thread checks the ones it takes by
/// [GraphBuilder](crate::poll::graph::GraphBuilder).
impl<'params, T: Types<'params>> Threaded for Node<'params, Sync, Sync, Deferred, T> {
    type ThreadId = T::ThreadId;
}
impl<'params, T: Types<'params>> Threaded for Node<'params, Sync, Async, Deferred, T> {
    type ThreadId = T::ThreadId;
}
impl<'params, T: Types<'params>> Threaded for Node<'params, Async, Sync, Deferred, T> {
    type ThreadId = T::ThreadId;
}
impl<'params, T: Types<'params>> Threaded for Node<'params, Async, Async, Deferred, T> {
    type ThreadId = T::ThreadId;
}

impl<'params, LeftEdge, RightEdge, OutEdge, T> Edge<graph::In<biunion::Left>>
    for Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
    type Message = Message<T::Left, T::Signal>;
}

impl<'params, LeftEdge, RightEdge, OutEdge, T> Edge<graph::In<biunion::Right>>
    for Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
    type Message = Message<T::Right, T::Signal>;
}

impl<'params, LeftEdge, RightEdge, OutEdge, T> Edge<graph::Out>
    for Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
    type Message = Message<T::Out, T::Signal>;
}

// ============================================================
// Constructor — both inputs deferred
// ============================================================

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Create a biunion node with two deferred inputs and deferred output.
    ///
    /// Resolve inputs and output via wiring methods:
    /// - `.input::<Left>()` / `.input::<Right>()` → Sync input
    /// - `up.via(node.at::<Left>())` / `up.via(node.at::<Right>())` → Async input
    /// - `.output()` → Sync output
    pub fn biunion<Left, Right, Out, SignalType, FactoryType>(
        &mut self,
        factory: FactoryType,
    ) -> Node<
        'params,
        Deferred,
        Deferred,
        Deferred,
        PollBiunion<Left, Right, Out, SignalType, ThreadIdType, FactoryType>,
    >
    where
        PollBiunion<Left, Right, Out, SignalType, ThreadIdType, FactoryType>:
            Types<'params, Factory = FactoryType, ThreadId = ThreadIdType>,
    {
        Node::deferred(factory, self.reservations())
    }
}

impl<'params, T: Types<'params>> Node<'params, Deferred, Deferred, Deferred, T> {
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
            // Reserved at mint: a node never added leaves its slots empty at build.
            reservation: Inputs {
                left: reservations.reserve(),
                right: reservations.reserve(),
            },
            factory,
            input: BuilderInput {
                left: Default::default(),
                right: Default::default(),
            },
            output: Null::new(),
            options,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// .input::<Side>() / .output() — Sync, in any order
// ============================================================

impl<'params, LeftEdge, RightEdge, OutEdge, T> Node<'params, LeftEdge, RightEdge, OutEdge, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
{
    /// Resolve side `S`'s input to [`Sync`]: a sync→poll bridge woken by its reserved node.
    pub fn input<S>(self) -> <S as ResolveInput<Sync, Self>>::Resolved
    where
        S: ResolveInput<Sync, Self>,
    {
        S::resolve(self)
    }
}

impl<'params, LeftEdge, RightEdge, T> Node<'params, LeftEdge, RightEdge, Deferred, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    T: Types<'params>,
{
    /// Resolve the output to [`Sync`].
    pub fn output(self) -> Node<'params, LeftEdge, RightEdge, Sync, T>
    where
        T::Out: Clone + Send + core::marker::Sync,
    {
        Node {
            reservation: self.reservation,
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

impl<'params, ConnectionType, RightEdge, OutEdge, T> Get<ConnectionType, biunion::Left>
    for Node<'params, Sync, RightEdge, OutEdge, T>
where
    ConnectionType: Connection + ?Sized,
    RightEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    T::Left: Send + core::marker::Sync,
    input::sync::Receiver<T::Left, T::Signal>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input.left.edge)
    }
}

impl<'params, ConnectionType, LeftEdge, OutEdge, T> Get<ConnectionType, biunion::Right>
    for Node<'params, LeftEdge, Sync, OutEdge, T>
where
    ConnectionType: Connection + ?Sized,
    LeftEdge: Kind,
    OutEdge: Kind,
    T: Types<'params>,
    T::Right: Send + core::marker::Sync,
    input::sync::Receiver<T::Right, T::Signal>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input.right.edge)
    }
}

// ============================================================
// Add<dyn Sink> — Sync output
// ============================================================

impl<'params, LeftEdge, RightEdge, T> Add<<Self as Outputs>::Sink>
    for Node<'params, LeftEdge, RightEdge, Sync, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    T: Types<'params>,
    T::Out: Clone + Send + core::marker::Sync,
{
    fn add(&mut self, connection: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.output.add(connection);
        Ok(())
    }
}

impl<'params, LeftEdge, RightEdge, T> Outputs for Node<'params, LeftEdge, RightEdge, Sync, T>
where
    LeftEdge: Kind,
    RightEdge: Kind,
    T: Types<'params>,
    T::Out: Clone + Send + core::marker::Sync,
{
    type Sink = dyn Sink<Message = Self::Message> + Send + core::marker::Sync + 'params;
}
