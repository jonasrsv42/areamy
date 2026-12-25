use crate::edge::fanout::Fanout;
use crate::node::biunion::Inputs;
use crate::node::biunion::Side;
use crate::node::biunion::work::{Biunion, Input, Types};
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// Options for a [Biunion]. They are set up front, since the node is created together with its
/// input edges and a bound can't be added to an edge later.
pub struct BiunionBuilder<'params, T: Types> {
    left: Option<NonZeroUsize>,
    right: Option<NonZeroUsize>,
    // Carries the node's types so they are inferred from its use, as with [Biunion::of].
    // `fn() ->` keeps the builder `Send + Sync` whatever the routine is.
    _biunion: PhantomData<fn() -> Biunion<'params, T>>,
}

impl<'params, T: Types> BiunionBuilder<'params, T> {
    pub(crate) fn new() -> Self {
        BiunionBuilder {
            left: None,
            right: None,
            _biunion: PhantomData,
        }
    }

    /// Keep at most `bound` messages waiting in the input at `multiplicity`, signals included.
    /// Whoever pushes has to wait while it is full. Each side has a bound of its own. Unbounded
    /// unless you set it.
    pub fn bounded<S: Side>(
        mut self,
        multiplicity: S,
        bound: impl Into<Option<NonZeroUsize>>,
    ) -> Self {
        *multiplicity.pick(&mut self.left, &mut self.right) = bound.into();
        self
    }

    pub fn build(self, routine: T::Routine) -> Biunion<'params, T> {
        Biunion {
            routine,
            workers: Inputs::default(),
            outputs: Fanout::new(),
            input: Input::new(self.left, self.right),
            pending: None,
        }
    }
}
