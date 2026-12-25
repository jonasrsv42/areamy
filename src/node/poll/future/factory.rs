use super::{FutureRoutine, Futures, Receivers, Senders};
use crate::error::Error;
use crate::node::poll::{IntoRoutineFactory, RoutineFactory, Wakers};
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// [RoutineFactory] of a [FutureRoutine], with its options. Made by [FutureRoutine::factory] or
/// [once::factory](super::once::factory).
pub struct Factory<InputType, OutputType, F, Fut> {
    futures: F,
    bound: Option<NonZeroUsize>,
    /// `fn` keeps the factory `Send` whatever the future.
    routine: PhantomData<fn() -> (InputType, OutputType, Fut)>,
}

impl<InputType, OutputType, F, Fut> Factory<InputType, OutputType, F, Fut> {
    pub(super) fn new(futures: F) -> Self {
        Self {
            futures,
            bound: None,
            routine: PhantomData,
        }
    }

    /// Caps every input and output queue at `bound`, each on its own; `None`, the default, is
    /// unbounded. The routine's queues, not the node's input edges (those are the node builder's
    /// `.bounded`). Close drops what the queues hold; Flush before closing to deliver it.
    /// See `bounded_line` in `src/tests/backpreassure/future.rs`.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }
}

impl<'params, InputType, OutputType, F, Fut>
    RoutineFactory<'params, Wakers<InputType::Wakers, OutputType::Wakers>>
    for Factory<InputType, OutputType, F, Fut>
where
    InputType: Receivers + 'params,
    OutputType: Senders + 'params,
    F: Futures<InputType, OutputType, Fut> + Send + 'params,
    Fut: Future<Output = Result<(), Error>> + 'params,
{
    type Routine = FutureRoutine<InputType, OutputType, F, Fut>;

    fn create(self, wakers: Wakers<InputType::Wakers, OutputType::Wakers>) -> Self::Routine {
        FutureRoutine {
            input: InputType::channel(wakers.input, wakers.work.clone(), self.bound),
            output: OutputType::channel(wakers.output, wakers.work, self.bound),
            futures: Some(self.futures),
            future: None,
        }
    }
}

impl<'params, InputType, OutputType, F, Fut>
    IntoRoutineFactory<
        'params,
        Wakers<InputType::Wakers, OutputType::Wakers>,
        (InputType, OutputType),
    > for F
where
    InputType: Receivers + 'params,
    OutputType: Senders + 'params,
    F: FnMut(InputType, OutputType) -> Fut + Send + 'params,
    Fut: Future<Output = Result<(), Error>> + 'params,
{
    type Factory = Factory<InputType, OutputType, F, Fut>;

    fn into_factory(self) -> Self::Factory {
        FutureRoutine::factory(self)
    }
}
