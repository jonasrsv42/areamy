use crate::edge::sync::Receiver;
use crate::node::bifurcation::Sides;
use crate::node::bifurcation::work::{Bifurcation, Types};
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// Options for a [Bifurcation]. They are set up front, since the node is created together with its
/// input edge and a bound can't be added to an edge later.
pub struct BifurcationBuilder<'params, T: Types> {
    bound: Option<NonZeroUsize>,
    // Carries the node's types so they are inferred from its use, as with [Bifurcation::of].
    // `fn() ->` keeps the builder `Send + Sync` whatever the routine is.
    _bifurcation: PhantomData<fn() -> Bifurcation<'params, T>>,
}

impl<'params, T: Types> BifurcationBuilder<'params, T> {
    pub(crate) fn new() -> Self {
        BifurcationBuilder {
            bound: None,
            _bifurcation: PhantomData,
        }
    }

    /// Keep at most `bound` messages waiting in the input, signals included. Whoever pushes has to
    /// wait while it is full. Unbounded unless you set it.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }

    pub fn build(self, routine: T::Routine) -> Bifurcation<'params, T> {
        let input = match self.bound {
            Some(bound) => Receiver::bounded(bound),
            None => Receiver::new(),
        };
        Bifurcation {
            routine,
            workers: Vec::new(),
            outputs: Sides::default(),
            input,
            pending: Sides::default(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::graph::{Get, TryPush};
    use crate::message::Message;
    use crate::node::bifurcation::routine::tests::HoldBifurcation;
    use crate::node::bifurcation::work::BifurcationConstraint;
    use crate::signal::Trackable;
    use crate::thread::DefaultThread;
    use crate::work::{Bifurcation, DynSink};
    use core::num::NonZeroUsize;

    type TestSignal = Trackable<&'static str>;
    type Hold = Bifurcation<
        'static,
        BifurcationConstraint<usize, usize, usize, TestSignal, DefaultThread, HoldBifurcation>,
    >;

    #[test]
    fn bounded_bifurcation_refuses_past_its_bound() {
        let bifurcation: Hold = Bifurcation::builder()
            .bounded(NonZeroUsize::MIN)
            .build(HoldBifurcation::new(1));
        let mut input: Box<DynSink<'static, Message<usize>>> = Get::get(&bifurcation).unwrap();
        assert_eq!(input.try_push(Message::Data(1)).unwrap(), TryPush::Pushed);
        assert_eq!(
            input.try_push(Message::Data(2)).unwrap(),
            TryPush::Full(Message::Data(2))
        );
    }
}
