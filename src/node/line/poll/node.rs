//! [Line], the poll node that runs a [LineRoutine](crate::poll::LineRoutine), from
//! [`Thread::line`](crate::poll::Thread::line).
//!
//! Its two kinds, input then output, say how each end is wired. Wiring an end changes its kind:
//!
//! - `.input()`: the input is Sync
//! - `up.via(line)`: the input is Async, and the line owns `up`
//! - `.output()`: the output is Sync
//! - `.sink(sink)`: the output is Direct
//!
//! So a line's state is its type, such as:
//!
//! - `Line<Deferred, Deferred>`: nothing wired, as `thread.line()` returns it
//! - `Line<Sync, Deferred>`: fed across threads; a node can own it, by `line.via(down)`
//! - `Line<Async, Sync>`: owns its parents, and pushes into every edge `pushes` adds
//!
//! `thread.add(line)` takes a wired input and any output; `line.via(down)` takes a wired input
//! and a Deferred output, which it wires when the graph is built.
//!
//! The input's node is reserved at mint, so nodes mint in any order and a node never added
//! leaves its slot empty at build.
//!
//! Stores a [RoutineFactory] instead of the routine. The factory is [Send]
//! (crosses threads during spawn). The routine is created on the async
//! thread and does NOT need to be [Send].

use super::builder::Options;
use super::types::{LineConstraint, Types};
use crate::edge::fanout::Fanout;
use crate::edge::rotate::Rotate;
use crate::edge::single::Single;
use crate::error::Error;
use crate::graph::{self, Add, Downstream, Edge, Get, In, Out, Outputs, Receivable};
use crate::message::Message;
use crate::node::line::poll::phases;
use crate::node::poll::factory::{IntoRoutineFactory, RoutineFactory, Wakers};
use crate::poll::edge::{self, Async, Deferred, Direct, InputKind, Null, OutputKind, Sync};
use crate::poll::graph::{Graph, GraphBuilder, Reservations};
use crate::poll::input::{self, Ready, Wired};
use crate::poll::thread::Thread;
use crate::poll::traits::Upstream;
use crate::poll::{Budget, DynSink, Phase, Sink};
use crate::thread::{ThreadId, Threaded};
use core::marker::PhantomData;

/// A poll node with one input and one output, wired as `InKind` and `OutKind` say. See the
/// [module docs](self) for its states.
#[must_use = "a node does nothing until owned (`via`) or added to a thread"]
pub struct Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
    factory: T::Factory,
    input: InKind::Input<'params, Message<T::In, T::Signal>, T::ThreadId>,
    output: OutKind::Output<'params, Message<T::Out, T::Signal>>,
    options: Options,
    _phantom: PhantomData<fn() -> T>,
}

// ============================================================
// graph::Node — all variants
// ============================================================

impl<'params, InKind, OutKind, T> graph::Node for Line<'params, InKind, OutKind, T>
where
    InKind: InputKind,
    OutKind: OutputKind,
    T: Types<'params>,
{
}

/// In every state its owner may take: an [output](Line::output) of its own can't be owned, and
/// naming its thread would put a thread mismatch ahead of that.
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

// ============================================================
// Constructors
// ============================================================

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Create a [Line] with neither end wired, running `routine`: an async fn, or a
    /// [RoutineFactory].
    ///
    /// Resolve input and output via wiring methods:
    /// - `.input()` → resolve input to Sync
    /// - `.output()` → resolve output to Sync
    /// - `up.via(node)` → Async input (adds parent `up`)
    /// - consumed by `node.via(down)` → Deferred output (Upstream)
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

/// Line<Deferred, Deferred> — unresolved, input slot reserved.
impl<'params, T: Types<'params>> Line<'params, Deferred, Deferred, T> {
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
            // Reserved at mint: a node never added leaves its slot empty at build.
            input: reservations.reserve(),
            output: Null::new(),
            options,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// .input(), then .output() or .sink(), in either order
// ============================================================

impl<'params, OutKind: OutputKind, T: Types<'params>> Line<'params, Deferred, OutKind, T> {
    /// Resolve input to [`Sync`]: a sync→poll bridge receiver woken by the reserved node.
    pub fn input(self) -> Line<'params, Sync, OutKind, T>
    where
        T::In: Send,
    {
        let waker = self.input.waker().clone();
        Line {
            factory: self.factory,
            input: input::sync::Input {
                edge: input::sync::Receiver::new(waker, self.options.bound),
                reserved: self.input,
            },
            output: self.output,
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

impl<'params, InKind: InputKind, T: Types<'params>> Line<'params, InKind, Deferred, T> {
    /// Resolve output to [`Sync`], which pushes into every edge `pushes` adds, so its data must be
    /// `Clone`. Data that isn't leaves a node by one edge: `.sink(..)`, or `node.via(consumer)`.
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
            input: self.input,
            output: Fanout::new(),
            options: self.options,
            _phantom: PhantomData,
        }
    }

    /// Resolve output to a caller-provided [`Sink`] — the value-resolving
    /// mirror of [`via`](crate::Via::via) on the output side. Single
    /// consumer: pushes move into the sink, never cloned.
    pub fn sink(
        self,
        sink: impl Sink<Message = <Self as Edge<Out>>::Message> + Send + 'params,
    ) -> Line<'params, InKind, Direct, T> {
        Line {
            factory: self.factory,
            input: self.input,
            output: Box::new(sink),
            options: self.options,
            _phantom: PhantomData,
        }
    }
}

// ============================================================
// own() — `up.via(line)`: Deferred→Async transition + Async→Async
// ============================================================

/// `up.via(line)`: first parent, input Deferred → Async.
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
            input: input::r#async::Input {
                parents: vec![Box::new(upstream)],
                reserved: self.input,
                bound: self.options.bound,
            },
            output: self.output,
            options: self.options,
            _phantom: PhantomData,
        })
    }
}

/// `up.via(line)`: further parent (fan-in), input stays Async.
impl<'params, OutKind, T, UpstreamType> Downstream<UpstreamType>
    for Line<'params, Async, OutKind, T>
where
    OutKind: OutputKind,
    T: Types<'params>,
    UpstreamType: Upstream<'params, Message = <Self as Edge<In>>::Message, ThreadId = T::ThreadId>,
{
    type Out = Self;

    fn own(mut self, upstream: UpstreamType) -> Result<Self, Error> {
        self.input.parents.push(Box::new(upstream));
        Ok(self)
    }
}

// ============================================================
// Get — Sync input only
// ============================================================

impl<'params, ConnectionType, OutKind, T> Get<ConnectionType> for Line<'params, Sync, OutKind, T>
where
    ConnectionType: ?Sized,
    OutKind: OutputKind,
    T: Types<'params>,
    input::sync::Receiver<<Self as Edge<In>>::Message>: Get<ConnectionType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(&self.input.edge)
    }
}

// ============================================================
// Add<DynSink> — Sync output only
// ============================================================

impl<'params, InKind, T> Add<<Self as Outputs>::Sink> for Line<'params, InKind, Sync, T>
where
    InKind: InputKind,
    T: Types<'params>,
    T::Out: Clone + Send,
{
    fn add(&mut self, connection: Box<<Self as Outputs>::Sink>) -> Result<(), Error> {
        self.output.add(connection);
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

// ============================================================
// Build — shared phase assembly
// ============================================================

/// Add a line node's three phases to `graph`, reading `input` and draining into `output`. Its
/// work and output slots are made here, after any parents of `input` were built.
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

// ============================================================
// GraphBuilder — calls factory.create() on the poll thread
// ============================================================

/// Any wired input, such as [Sync] or [Async], and any output. `Self: Send` repeats
/// [GraphBuilder]'s own bound: every state is, but not visibly for any kind.
impl<'params, InKind, OutKind, T> GraphBuilder<'params, T::ThreadId>
    for Line<'params, InKind, OutKind, T>
where
    InKind: Wired,
    OutKind: OutputKind,
    T: Types<'params>,
    OutKind::Built<'params, Message<T::Out, T::Signal>>:
        Rotate<Message = Message<T::Out, T::Signal>>,
    Self: Send,
{
    fn build(self: Box<Self>, graph: &mut Graph<'params, T::ThreadId>) -> Result<(), Error> {
        let input = InKind::ready(self.input, graph)?;
        let output: OutKind::Built<'params, _> = self.output.into();
        assemble::<T, _, _>(self.factory, input, output, self.options.budget, graph);
        Ok(())
    }
}

// ============================================================
// Upstream — calls factory.create() on async thread
// ============================================================

/// Any wired input; the output is the edge its owner made.
impl<'params, InKind, T> Upstream<'params> for Line<'params, InKind, Deferred, T>
where
    InKind: Wired,
    T: Types<'params>,
    Self: Send,
{
    fn build(
        self: Box<Self>,
        edge: edge::Sender<Self::Message>,
        graph: &mut Graph<'params, T::ThreadId>,
    ) -> Result<(), Error> {
        let input = InKind::ready(self.input, graph)?;
        let output = Single::from(edge);
        assemble::<T, _, _>(self.factory, input, output, self.options.budget, graph);
        Ok(())
    }
}
