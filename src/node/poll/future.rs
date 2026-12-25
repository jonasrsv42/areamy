//! What every async fn's routine shares, whatever its node.

use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// [RoutineFactory](crate::poll::RoutineFactory) of an async fn's routine, with its options. Made
/// by the routine's `factory`, e.g.
/// [FutureRoutine::factory](crate::poll::FutureRoutine::factory).
pub struct Factory<RoutineType, F> {
    pub(crate) factory: F,
    pub(crate) bound: Option<NonZeroUsize>,
    /// `fn` keeps the factory `Send` whatever the routine.
    routine: PhantomData<fn() -> RoutineType>,
}

impl<RoutineType, F> Factory<RoutineType, F> {
    pub(crate) fn new(factory: F) -> Self {
        Self {
            factory,
            bound: None,
            routine: PhantomData,
        }
    }

    /// Caps each input queue and the output queue at `bound`; `None` is unbounded. The routine's
    /// queues, not the node's input edges (those are the node builder's `.bounded`). Close drops
    /// what the queues hold; Flush before closing to deliver it.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }
}
