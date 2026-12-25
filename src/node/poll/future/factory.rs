use super::{FutureRoutine, Futures, Receivers, Senders};
use crate::error::Error;
use crate::node::poll::{IntoRoutineFactory, RoutineFactory, Wakers};
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// An `async fn` with its options, not running yet. The routine is made from it once we are on the
/// poll thread.
pub struct Factory<InputType, OutputType, F, Fut> {
    futures: F,
    bound: Option<NonZeroUsize>,
    /// A `fn` pointer, so that the factory is `Send` even if the future isn't.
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

    /// Keep at most `bound` messages waiting in each queue between the node and the `async fn`, so
    /// they can't grow forever when one side is slow. Unbounded unless you set it. The input edge
    /// of the node has a bound of its own.
    ///
    /// When the node closes the `async fn` does not run again. Input it has not read yet is
    /// dropped, and output it has sent is only delivered until an edge refuses. Flush first if you
    /// need all of it.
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
