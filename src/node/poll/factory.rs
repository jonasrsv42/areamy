//! How a poll node's routine is made on its thread: a [RoutineFactory] from the node's [Wakers].

use crate::poll::Context;
use crate::wake::LocalWaker;

/// What a poll node hands its routine at construction: its I/O phases' wakers and its own
/// context. Where a node has several inputs or outputs, their wakers come as its bundle, e.g. a
/// biunion's `Wakers<Inputs<LocalWaker>>`, read as `wakers.input.left`.
///
/// - `input` wakes the input phase (drains the input edge). Wake it after
///   [crate::node::routine::Accept::Full] once room frees.
/// - `work` is the work phase's context (the phase that polls the routine): the very one the
///   routine is polled with, so its wakers `will_wake` the `cx` a future sees, and its timer
///   re-polls the routine at a deadline.
/// - `output` wakes the output phase (drains the routine's output).
///
/// Polls don't follow wake order: see [wake order](crate::poll#wake-order).
pub struct Wakers<InputType = LocalWaker, OutputType = LocalWaker> {
    pub input: InputType,
    pub work: Context,
    pub output: OutputType,
}

/// Makes a poll node's routine from the node's [Wakers], on the node's thread: the factory is
/// [Send], the routine need not be. Both may borrow for `'params`.
///
/// Any `FnOnce` from the wakers to a routine is one, such as a routine's constructor. The routine
/// implements its node's routine trait, e.g. [LineRoutine](crate::poll::LineRoutine), whose
/// [contract](crate::node::line::poll::routine) is in short:
///
/// - after producing output, wake `output`;
/// - after refusing a message ([Accept::Full](crate::Accept::Full)), wake `input` once it fits;
/// - `poll` returns `Pending`, and `Ready` once per Flush, when the segment is done. A Flush polls
///   it once and a message doesn't: for any other poll, wake `work`.
///
/// ```
/// use areamy::poll::{self, Context, Wakers};
/// use areamy::{Accept, Error, Flush, Next, Poll, TrySend};
///
/// struct Double {
///     value: Option<usize>,
///     flushing: bool,
///     wakers: Wakers,
/// }
///
/// impl TrySend<usize> for Double {
///     fn try_send(&mut self, value: usize) -> Result<Accept<usize>, Error> {
///         if self.value.is_some() {
///             return Ok(Accept::Full(value));
///         }
///         self.value = Some(value * 2);
///         self.wakers.output.wake();
///         Ok(Accept::Accepted)
///     }
/// }
///
/// impl Next<usize> for Double {
///     fn next(&mut self) -> Result<Option<usize>, Error> {
///         if self.value.is_some() {
///             self.wakers.input.wake();
///         }
///         Ok(self.value.take())
///     }
/// }
///
/// impl Flush for Double {
///     fn flush(&mut self) -> Result<(), Error> {
///         self.flushing = true;
///         Ok(())
///     }
/// }
///
/// impl Poll for Double {
///     fn poll(&mut self, _: &mut Context) -> Result<core::task::Poll<()>, Error> {
///         Ok(match core::mem::take(&mut self.flushing) {
///             true => core::task::Poll::Ready(()),
///             false => core::task::Poll::Pending,
///         })
///     }
/// }
///
/// impl poll::LineRoutine<usize, usize> for Double {}
///
/// # let mut thread = poll::Thread::<areamy::DefaultThread>::new();
/// let node = thread.line(|wakers| Double { value: None, flushing: false, wakers });
/// # let _ = areamy::Writes::writer(&node.input());
/// ```
pub trait RoutineFactory<'params, WakersType>: Send + 'params {
    type Routine: 'params;
    fn create(self, wakers: WakersType) -> Self::Routine;
}

impl<'params, WakersType, F, R> RoutineFactory<'params, WakersType> for F
where
    F: FnOnce(WakersType) -> R + Send + 'params,
    R: 'params,
{
    type Routine = R;
    fn create(self, wakers: WakersType) -> R {
        self(wakers)
    }
}

/// What a poll node takes as its routine: an async fn, run as a
/// [FutureRoutine](crate::poll::future::FutureRoutine), or a [RoutineFactory]. See
/// [Routines](crate::poll#routines).
///
/// `Marker` tells the two apart and is always inferred.
///
/// A closure is called for every segment, so one that moves a capture into its future goes through
/// [once::factory](crate::poll::future::once::factory), for a single segment.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be the routine of this poll node",
    note = "pass an `async fn` from the node's input to its output, e.g. `async fn(Receiver<In>, Sender<Out>) -> Result<(), Error>`",
    note = "several inputs are one parameter, and so are several outputs: a bundle, e.g. `Inputs<Receiver<Left>, Receiver<Right>>`",
    note = "for a hand-written routine, pass a closure that makes it from `{WakersType}`"
)]
pub trait IntoRoutineFactory<'params, WakersType, Marker> {
    type Factory: RoutineFactory<'params, WakersType>;
    fn into_factory(self) -> Self::Factory;
}

impl<'params, WakersType, F> IntoRoutineFactory<'params, WakersType, ()> for F
where
    F: RoutineFactory<'params, WakersType>,
{
    type Factory = F;
    fn into_factory(self) -> F {
        self
    }
}
