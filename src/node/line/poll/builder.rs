use super::node::Line;
use super::types::{LineConstraint, Types};
use crate::node::poll::{IntoRoutineFactory, Wakers};
use crate::poll::edge::Deferred;
use crate::poll::{Budget, Builder, Thread};
use crate::thread::ThreadId;
use core::num::NonZeroUsize;

/// Kept in the node, because the edges they apply to are only created later.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct Options {
    /// Messages each input edge holds; `None` is unbounded.
    pub(crate) bound: Option<NonZeroUsize>,
    pub(crate) budget: Budget,
}

/// Options for a poll line, as in `thread.builder().line().bounded(bound).build(routine)`. They
/// come before the line itself, because connecting an input creates its edge right away.
#[must_use = "build the line with `.build(routine)`"]
pub struct LineBuilder<'thread, 'params, ThreadIdType: ThreadId> {
    thread: &'thread mut Thread<'params, ThreadIdType>,
    options: Options,
}

impl<'thread, 'params, ThreadIdType: ThreadId> Builder<'thread, 'params, ThreadIdType> {
    pub fn line(self) -> LineBuilder<'thread, 'params, ThreadIdType> {
        LineBuilder {
            thread: self.thread,
            options: Options::default(),
        }
    }
}

impl<'thread, 'params, ThreadIdType: ThreadId> LineBuilder<'thread, 'params, ThreadIdType> {
    /// Hold at most `bound` messages, signals included, in each edge into the node. Producers wait
    /// while theirs is full. `None`, the default, is unbounded.
    ///
    /// Closing does not wait for the routine to finish, so messages can get lost. Flush first if
    /// you need all of them.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.options.bound = bound.into();
        self
    }

    /// How much the node may do per poll before it lets the others on its thread run.
    pub fn budget(mut self, budget: Budget) -> Self {
        self.options.budget = budget;
        self
    }

    pub fn build<InType, OutType, SignalType, RoutineType, FactoryType, Marker>(
        self,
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
        Line::with_options(
            routine.into_factory(),
            self.thread.reservations(),
            self.options,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::{BUDGET, Thread};

    crate::thread_id!(TestThread);

    #[test]
    fn options_default_to_unbounded_with_the_default_budget() {
        let mut thread = Thread::<TestThread>::new();
        let options = thread.builder().line().options;
        assert_eq!(options.bound, None);
        assert_eq!(options.budget.input.get(), BUDGET);
        assert_eq!(options.budget.output.get(), BUDGET);
    }

    #[test]
    fn bounded_and_budget_set_the_options() {
        let mut thread = Thread::<TestThread>::new();
        let budget = Budget::default().input(NonZeroUsize::MIN);
        let options = thread
            .builder()
            .line()
            .bounded(NonZeroUsize::MIN)
            .budget(budget)
            .options;
        assert_eq!(options.bound, Some(NonZeroUsize::MIN));
        assert_eq!(options.budget, budget);
    }
}
