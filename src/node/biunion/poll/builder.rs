use super::node::Biunion;
use super::types::{BiunionConstraint, Types};
use crate::node::biunion::{Inputs, Side};
use crate::node::poll::{IntoRoutineFactory, Wakers};
use crate::poll::edge::Deferred;
use crate::poll::{Budget, Builder, Thread};
use crate::thread::ThreadId;
use crate::wake::LocalWaker;
use core::num::NonZeroUsize;

/// Kept in the node, because the edges they apply to are only created later.
#[derive(Default, Clone, Copy)]
pub(crate) struct Options {
    /// Messages each input edge of a side holds; `None` is unbounded.
    pub(crate) bound: Inputs<Option<NonZeroUsize>, Option<NonZeroUsize>>,
    /// Each side gets the whole input budget for itself.
    pub(crate) budget: Budget,
}

/// Options for a poll biunion, as in
/// `thread.builder().biunion().bounded(Left, bound).build(routine)`. They come before the biunion
/// itself, because connecting an input creates its edge right away.
#[must_use = "build the biunion with `.build(routine)`"]
pub struct BiunionBuilder<'thread, 'params, ThreadIdType: ThreadId> {
    thread: &'thread mut Thread<'params, ThreadIdType>,
    options: Options,
}

impl<'thread, 'params, ThreadIdType: ThreadId> Builder<'thread, 'params, ThreadIdType> {
    pub fn biunion(self) -> BiunionBuilder<'thread, 'params, ThreadIdType> {
        BiunionBuilder {
            thread: self.thread,
            options: Options::default(),
        }
    }
}

impl<'thread, 'params, ThreadIdType: ThreadId> BiunionBuilder<'thread, 'params, ThreadIdType> {
    /// Hold at most `bound` messages, signals included, in each edge into this side. Producers wait
    /// while theirs is full. `None`, the default, is unbounded.
    ///
    /// Closing does not wait for the routine to finish, so messages can get lost. Flush first if
    /// you need all of them.
    pub fn bounded<S: Side>(
        mut self,
        multiplicity: S,
        bound: impl Into<Option<NonZeroUsize>>,
    ) -> Self {
        let Inputs { left, right } = &mut self.options.bound;
        *multiplicity.pick(left, right) = bound.into();
        self
    }

    /// How much the node may do per poll before it lets the others on its thread run.
    pub fn budget(mut self, budget: Budget) -> Self {
        self.options.budget = budget;
        self
    }

    pub fn build<LeftType, RightType, OutType, SignalType, RoutineType, FactoryType, Marker>(
        self,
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
        Biunion::with_options(
            routine.into_factory(),
            self.thread.reservations(),
            self.options,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::biunion::{Left, Right};
    use crate::poll::Thread;

    crate::thread_id!(TestThread);

    #[test]
    fn bounded_sets_only_its_side_and_budget_the_options() {
        let mut thread = Thread::<TestThread>::new();
        let budget = Budget::default().output(NonZeroUsize::MIN);
        let two = NonZeroUsize::MIN.saturating_add(1);
        let options = thread
            .builder()
            .biunion()
            .bounded(Left, NonZeroUsize::MIN)
            .bounded(Right, two)
            .budget(budget)
            .options;
        assert_eq!(options.bound.left, Some(NonZeroUsize::MIN));
        assert_eq!(options.bound.right, Some(two));
        assert_eq!(options.budget, budget);
    }
}
