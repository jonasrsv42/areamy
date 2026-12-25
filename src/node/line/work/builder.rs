use crate::edge::fanout::Fanout;
use crate::edge::sync::Receiver;
use crate::node::line::work::{Line, Types};
use core::marker::PhantomData;
use core::num::NonZeroUsize;

/// Options for a [Line]. They are set up front, since the node is created together with its input
/// edge and a bound can't be added to an edge later.
pub struct LineBuilder<'params, T: Types> {
    bound: Option<NonZeroUsize>,
    // Carries the line's types so they are inferred from its use, as with [Line::of]. `fn() ->`
    // keeps the builder `Send + Sync` whatever the routine is.
    _line: PhantomData<fn() -> Line<'params, T>>,
}

impl<'params, T: Types> LineBuilder<'params, T> {
    pub(crate) fn new() -> Self {
        LineBuilder {
            bound: None,
            _line: PhantomData,
        }
    }

    /// Keep at most `bound` messages waiting in the input, signals included. Whoever pushes has to
    /// wait while it is full. Unbounded unless you set it.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }

    pub fn build(self, worker: T::Routine) -> Line<'params, T> {
        let input = match self.bound {
            Some(bound) => Receiver::bounded(bound),
            None => Receiver::new(),
        };
        Line {
            worker,
            workers: Vec::new(),
            outputs: Fanout::new(),
            input,
            pending: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::graph::{Get, TryPush};
    use crate::message::Message;
    use crate::node::line::routine::tests::MockWaitLine;
    use crate::node::line::work::LineConstraint;
    use crate::signal::Trackable;
    use crate::thread::DefaultThread;
    use crate::work::{DynSink, Line};
    use core::num::NonZeroUsize;

    type TestSignal = Trackable<&'static str>;

    #[test]
    fn bounded_line_refuses_past_its_bound() {
        let line: Line<LineConstraint<usize, usize, TestSignal, DefaultThread, MockWaitLine>> =
            Line::builder()
                .bounded(NonZeroUsize::MIN)
                .build(MockWaitLine::new(1));
        let mut input: Box<DynSink<'static, Message<usize>>> = Get::get(&line).unwrap();
        assert_eq!(input.try_push(Message::Data(1)).unwrap(), TryPush::Pushed);
        assert_eq!(
            input.try_push(Message::Data(2)).unwrap(),
            TryPush::Full(Message::Data(2))
        );
    }
}
