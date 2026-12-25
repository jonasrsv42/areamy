/// Makes a poll node's routine from the node's [Wakers](crate::poll::Wakers), on the node's thread:
/// the factory is [Send], the routine need not be, so it can hold e.g. an `Rc`. Both may borrow for
/// `'params`.
///
/// Any `FnOnce` from the wakers to a routine is one, such as a routine's constructor. The routine
/// implements its node's routine trait, e.g. [LineRoutine](crate::poll::LineRoutine).
///
/// # Contract
///
/// What a routine written by hand owes its node; a [FutureRoutine](crate::poll::FutureRoutine)
/// keeps it by construction. A wake it misses is a deadlock.
///
/// - [TrySend](crate::TrySend) never blocks. After [Accept::Full](crate::Accept::Full), wake
///   `input` once room frees, once per refusal: a wake while still full just burns a poll. The node
///   retries the held message before it takes anything else. Refuse with nothing accepted only if
///   something other than input will free room, otherwise the wake never comes.
/// - [Flush](crate::Flush) can't refuse: it may arrive while full and must be absorbed.
/// - [Next](crate::Next) is called only once `output` is woken: wake it after producing. It gives
///   data, not readiness, which would be a second protocol, and the node doesn't wake `work` per
///   output taken: a routine that bounds its output wakes whatever waits on the room it freed.
/// - [Poll](crate::Poll) returns `Pending`, and `Ready` once per Flush, when the segment is done. A
///   Flush polls it once and a message doesn't: for any other poll, wake `work`, or hand its waker
///   to what will, e.g. a timer. `Ready` with no Flush to finish is a fatal error, and so is
///   [Closed](crate::error::ErrorKind::Closed).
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
