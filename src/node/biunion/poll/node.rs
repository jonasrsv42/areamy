//! The poll node with two inputs. Its type remembers how each side is connected, and an input is
//! picked with `at`, as in `node.at(Left).input()`.

use super::builder::Options;
use super::types::{BiunionConstraint, Types};
use crate::edge::fanout::Fanout;
use crate::error::Error;
use crate::graph::{self, Add, Edge, Get, In, Out, Outputs};
use crate::message::Message;
use crate::node::biunion::{self, Inputs};
use crate::node::poll::{IntoRoutineFactory, Wakers};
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

/// A poll node with two inputs and one output. `LeftKind`, `RightKind` and `OutKind` tell how each
/// is connected so far.
#[must_use = "a node does nothing until owned (`via`) or added to a thread"]
pub struct Biunion<'params, LeftKind, RightKind, OutKind, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    pub(crate) factory: T::Factory,
    pub(crate) inputs: Inputs<
        LeftKind::Input<'params, Message<T::Left, T::Signal>, T::ThreadId>,
        RightKind::Input<'params, Message<T::Right, T::Signal>, T::ThreadId>,
    >,
    pub(crate) output_end: OutKind::Output<'params, Message<T::Out, T::Signal>>,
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

/// Only with a [Deferred] output, since only then can another node own this one.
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

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Create a [Biunion], not connected to anything yet. `routine` is usually an `async fn`, see
    /// [routines](crate::poll#routines).
    ///
    /// Every node made from a thread has to end up in it. Either [add](Thread::add) it, or connect
    /// it with `via` to a node that is added. If you leave one out the whole thread fails when it
    /// starts.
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

    /// The inputs get their places in the graph already here, so that producers have something to
    /// wake before the thread runs.
    pub(crate) fn with_options(
        factory: T::Factory,
        reservations: &mut Reservations<T::ThreadId>,
        options: Options,
    ) -> Self {
        Self {
            factory,
            inputs: Inputs {
                left: reservations.reserve(),
                right: reservations.reserve(),
            },
            output_end: Null::new(),
            options,
            _phantom: PhantomData,
        }
    }
}

impl<'params, LeftKind, RightKind, T> Biunion<'params, LeftKind, RightKind, Deferred, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
{
    /// Open the output, so that any number of consumers can be added with `pushes`. Each of them
    /// gets a copy, so the data has to be [Clone]. If yours can't be, hand the node to its one
    /// consumer with `via`.
    pub fn output(self) -> Biunion<'params, LeftKind, RightKind, Sync, T>
    where
        T::Out: Clone + Send,
    {
        Biunion {
            factory: self.factory,
            inputs: self.inputs,
            output_end: Fanout::new(),
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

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
        Get::get(&self.inputs.left.edge)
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
        Get::get(&self.inputs.right.edge)
    }
}

impl<'params, LeftKind, RightKind, T> Add<<Self as Outputs>::Sink>
    for Biunion<'params, LeftKind, RightKind, Sync, T>
where
    LeftKind: InputKind,
    RightKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    fn add(&mut self, connection: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.output_end.add(connection);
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
