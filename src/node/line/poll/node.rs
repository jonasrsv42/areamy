//! A poll node remembers in its type how it is connected. It starts with nothing connected, and
//! each step gives back a node of a new type:
//!
//! ```
//! # use areamy::poll::future::{Receiver, Sender};
//! # use areamy::{DefaultThread, Error, Message, Pushes, poll, sync};
//! # async fn run(_: Receiver<usize>, _: Sender<usize>) -> Result<(), Error> { Ok(()) }
//! # let mut thread = poll::Thread::<DefaultThread>::new();
//! let line = thread.line(run);     // Line<Deferred, Deferred>
//! let line = line.input();         // Line<Sync, Deferred>
//! let mut line = line.output();    // Line<Sync, Sync>
//! # line.pushes(&sync::Receiver::<Message<usize>>::new()).unwrap();
//! ```
//!
//! So a mistake, like adding a node without an input to a thread, does not compile.

use super::builder::Options;
use super::types::{LineConstraint, Types};
use crate::edge::fanout::Fanout;
use crate::edge::rotate::Rotate;
use crate::edge::single::Single;
use crate::error::Error;
use crate::graph::{self, Add, Downstream, Edge, Get, In, Out, Outputs, Receivable};
use crate::message::Message;
use crate::node::line::poll::phases;
use crate::node::poll::{IntoRoutineFactory, RoutineFactory, Wakers};
use crate::poll::edge::{self, Async, Deferred, Direct, InputKind, Null, OutputKind, Sync};
use crate::poll::graph::{Graph, GraphBuilder, Reservations};
use crate::poll::input::{self, Connected, Ready};
use crate::poll::thread::Thread;
use crate::poll::traits::Upstream;
use crate::poll::{Budget, DynSink, Phase, Sink};
use crate::thread::{ThreadId, Threaded};
use core::marker::PhantomData;

/// A poll node with one input and one output. `InKind` and `OutKind` tell how each is connected so
/// far, see the [module docs](self).
#[must_use = "a node does nothing until owned (`via`) or added to a thread"]
pub struct Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    factory: T::Factory,
    input_end: InKind::Input<'params, Message<T::In, T::Signal>, T::ThreadId>,
    output_end: OutKind::Output<'params, Message<T::Out, T::Signal>>,
    options: Options,
    _phantom: PhantomData<fn() -> T>,
}

impl<'params, InKind, OutKind, T> graph::Node for Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
}

/// Only with a [Deferred] output, since only then can another node own this one. For the other
/// outputs the compiler would complain about the thread, instead of about the output that is
/// already taken.
impl<'params, InKind, T> Threaded for Line<'params, InKind, Deferred, T>
where
    InKind: InputKind,
    T: Types<'params>,
{
    type ThreadId = T::ThreadId;
}

impl<'params, InKind, OutKind, T> Edge<In> for Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    type Message = Message<T::In, T::Signal>;
}

impl<'params, InKind, OutKind, T> Edge<Out> for Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    type Message = Message<T::Out, T::Signal>;
}

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Create a [Line], not connected to anything yet. `routine` is usually an `async fn`, see
    /// [routines](crate::poll#routines).
    ///
    /// Every node made from a thread has to end up in it. Either [add](Thread::add) it, or connect
    /// it with `via` to a node that is added. If you leave one out the whole thread fails when it
    /// starts.
    pub fn line<InType, OutType, SignalType, RoutineType, FactoryType, Marker>(
        &mut self,
        routine: RoutineType,
    ) -> Line<
        'params,
        Deferred,
        Deferred,
        LineConstraint<InType, OutType, SignalType, ThreadIdType, FactoryType>,
    >
    where
        RoutineType: IntoRoutineFactory<'params, Wakers, Marker, Factory = FactoryType>,
        LineConstraint<InType, OutType, SignalType, ThreadIdType, FactoryType>:
            Types<'params, Factory = FactoryType, ThreadId = ThreadIdType>,
    {
        Line::deferred(routine.into_factory(), self.reservations())
    }
}

impl<'params, T: Types<'params>> Line<'params, Deferred, Deferred, T> {
    pub(crate) fn deferred(
        factory: T::Factory,
        reservations: &mut Reservations<T::ThreadId>,
    ) -> Self {
        Self::with_options(factory, reservations, Options::default())
    }

    /// The input gets its place in the graph already here, so that producers have something to wake
    /// before the thread runs.
    pub(crate) fn with_options(
        factory: T::Factory,
        reservations: &mut Reservations<T::ThreadId>,
        options: Options,
    ) -> Self {
        Self {
            factory,
            input_end: reservations.reserve(),
            output_end: Null::new(),
            options,
            _phantom: PhantomData,
        }
    }
}

impl<'params, OutKind: OutputKind, T: Types<'params>> Line<'params, Deferred, OutKind, T> {
    /// Open the input, so that producers on any thread can push into it.
    pub fn input(self) -> Line<'params, Sync, OutKind, T>
    where
        T::In: Send,
    {
        let waker = self.input_end.waker().clone();
        Line {
            factory: self.factory,
            input_end: input::sync::Input {
                edge: input::sync::Receiver::new(waker, self.options.bound),
                reserved: self.input_end,
            },
            output_end: self.output_end,
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

impl<'params, InKind: InputKind, T: Types<'params>> Line<'params, InKind, Deferred, T> {
    /// Open the output, so that any number of consumers can be added with `pushes`. Each of them
    /// gets a copy, so the data has to be [Clone]. If yours can't be, hand the node to its one
    /// consumer with `via`.
    ///
    /// Without `Clone` this does not compile:
    ///
    /// ```compile_fail,E0277
    /// use areamy::poll::future::{Input, input, output};
    /// use areamy::{DefaultThread, Message, Pushes, poll, sync::Receiver};
    ///
    /// struct NotClone;
    ///
    /// let mut thread = poll::Thread::<DefaultThread>::new();
    /// let mut node = thread
    ///     .line(|input: input::Receiver<usize>, output: output::Sender<NotClone>| async move {
    ///         while let Input::Data(_) = input.recv().await? {
    ///             output.send(NotClone).await?;
    ///         }
    ///         Ok(())
    ///     })
    ///     .input()
    ///     .output();
    /// let downstream = Receiver::<Message<NotClone>>::new();
    /// node.pushes(&downstream).unwrap();
    /// ```
    pub fn output(self) -> Line<'params, InKind, Sync, T>
    where
        T::Out: Clone + Send,
    {
        Line {
            factory: self.factory,
            input_end: self.input_end,
            output_end: Fanout::new(),
            options: self.options,
            _phantom: PhantomData,
        }
    }

    /// Send the output into a [`Sink`] of your own. It is the only consumer, so messages are moved
    /// into it and never cloned.
    pub fn sink(
        self,
        sink: impl Sink<Message = <Self as Edge<Out>>::Message> + Send + 'params,
    ) -> Line<'params, InKind, Direct, T> {
        Line {
            factory: self.factory,
            input_end: self.input_end,
            output_end: Box::new(sink),
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

/// This is `up.via(line)`. The line now owns `up` and gets its input from it.
impl<'params, OutKind, T, UpstreamType> Downstream<UpstreamType>
    for Line<'params, Deferred, OutKind, T>
where
    OutKind: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Line<'params, Async, OutKind, T>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        Ok(Line {
            factory: self.factory,
            input_end: input::r#async::Input {
                parents: vec![Box::new(upstream)],
                reserved: self.input_end,
                bound: self.options.bound,
            },
            output_end: self.output_end,
            options: self.options,
            _phantom: PhantomData,
        })
    }
}

/// This is `up.via(line)` once more, since a line can own several upstreams.
impl<'params, OutKind, T, UpstreamType> Downstream<UpstreamType>
    for Line<'params, Async, OutKind, T>
where
    OutKind: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Self;

    fn own(mut self, upstream: UpstreamType) -> Result<Self, Error> {
        self.input_end.parents.push(Box::new(upstream));
        Ok(self)
    }
}

impl<'params, ConnectionType, OutKind, T> Get<ConnectionType> for Line<'params, Sync, OutKind, T>
where
    ConnectionType: ?Sized,
    OutKind: OutputKind,
    T: Types<'params>,
    input::sync::Receiver<<Self as Edge<In>>::Message>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input_end.edge)
    }
}

impl<'params, InKind, T> Add<<Self as Outputs>::Sink> for Line<'params, InKind, Sync, T>
where
    InKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    fn add(&mut self, connection: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.output_end.add(connection);
        Ok(())
    }
}

impl<'params, InKind, T> Outputs for Line<'params, InKind, Sync, T>
where
    InKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    type Sink = DynSink<'params, Self::Message>;
}

/// Turns the description of a node into running phases. This is where the routine is created. We
/// are on the poll thread now, so it does not have to be [Send].
fn assemble<'params, T, TargetType, OutputType>(
    factory: T::Factory,
    input: Ready<TargetType, T::ThreadId>,
    output: OutputType,
    budget: Budget,
    graph: &mut Graph<'params, T::ThreadId>,
) where
    T: Types<'params>,
    TargetType: Receivable<Message = Message<T::In, T::Signal>> + 'params,
    OutputType: Rotate<Message = Message<T::Out, T::Signal>> + 'params,
{
    let work = graph.slot();
    let output_slot = graph.slot();
    let input_waker = input.slot.cx().wake.local.clone();
    let routine = factory.create(Wakers {
        input: input_waker.clone(),
        work: work.cx().clone(),
        output: output_slot.cx().wake.local.clone(),
    });
    let (input_phase, work_phase, output_phase) = phases::PhaseConstraint::phases(
        Phase {
            target: input.target,
            waker: input_waker,
        },
        Phase {
            target: routine,
            waker: work.cx().wake.local.clone(),
        },
        output,
        output_slot.cx().wake.clone(),
        budget,
    );
    graph.add(input.slot, input_phase);
    graph.add(work, work_phase);
    graph.add(output_slot, output_phase);
}

/// `Self: Send` looks redundant, but the compiler can't see it while `InKind` and `OutKind` are
/// generic.
impl<'params, InKind, OutKind, T> GraphBuilder<'params, T::ThreadId>
    for Line<'params, InKind, OutKind, T>
where
    InKind: Connected,
    OutKind: OutputKind,
    T: Types<'params>,
    OutKind::Built<'params, Message<T::Out, T::Signal>>:
        Rotate<Message = Message<T::Out, T::Signal>>,
    Self: Send,
{
    fn build(self: Box<Self>, graph: &mut Graph<'params, T::ThreadId>) -> Result<(), Error> {
        let input = InKind::ready(self.input_end, graph)?;
        let output: OutKind::Built<'params, _> = self.output_end.into();
        assemble::<T, _, _>(self.factory, input, output, self.options.budget, graph);
        Ok(())
    }
}

/// For when another node owns this one. The owner gives it an edge to push into, and both end up in
/// the same graph.
impl<'params, InKind, T> Upstream<'params> for Line<'params, InKind, Deferred, T>
where
    InKind: Connected,
    T: Types<'params>,
    Self: Send,
{
    fn build(
        self: Box<Self>,
        edge: edge::Sender<Self::Message>,
        graph: &mut Graph<'params, T::ThreadId>,
    ) -> Result<(), Error> {
        let input = InKind::ready(self.input_end, graph)?;
        let output = Single::from(edge);
        assemble::<T, _, _>(self.factory, input, output, self.options.budget, graph);
        Ok(())
    }
}
