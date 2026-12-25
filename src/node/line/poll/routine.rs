//! A [LineRoutine] for poll nodes, which can refuse a message instead of blocking. Work nodes have
//! [one of their own](crate::node::line::routine::LineRoutine).

use crate::node::routine;
use crate::poll::future::{FutureRoutine, Receiver, Sender};

/// What a poll [Line](crate::poll::Line) runs. Usually that is an `async fn`. If you write one by
/// hand you promise to keep the [contract](crate::poll::RoutineFactory#contract).
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a poll line routine from `{InType}` to `{OutType}`",
    note = "needs the supertraits of `poll::LineRoutine` and an explicit `impl poll::LineRoutine<{InType}, {OutType}> for {Self}`"
)]
pub trait LineRoutine<InType, OutType>:
    routine::TrySend<InType> + routine::Next<OutType> + routine::Flush + routine::Poll
{
}

impl<InType, OutType, F, Fut> LineRoutine<InType, OutType>
    for FutureRoutine<Receiver<InType>, Sender<OutType>, F, Fut>
where
    Self: routine::Poll,
{
}

#[cfg(test)]
pub mod tests {
    use super::LineRoutine;
    use crate::error::Error;
    use crate::poll::Context;
    use crate::poll::context::mock::noop_context;
    use crate::wake::LocalWaker;
    use crate::wake::mock::noop_local_waker;
    use crate::{Accept, Next, TrySend};
    use alloc::collections::VecDeque;

    pub struct MockLine {
        state: usize,
        output: VecDeque<usize>,
        /// Output's waker, woken per output.
        waker: LocalWaker,
        pub poll_count: usize,
        flushed: bool,
    }

    impl MockLine {
        pub fn new(wakers: crate::poll::Wakers) -> Self {
            MockLine {
                state: 0,
                output: VecDeque::new(),
                waker: wakers.output,
                poll_count: 0,
                flushed: false,
            }
        }
    }

    impl crate::TrySend<usize> for MockLine {
        fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
            self.state += message;
            self.output.push_back(self.state * 2);
            self.waker.wake();
            Ok(Accept::Accepted)
        }
    }

    impl crate::Next<usize> for MockLine {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.output.pop_front())
        }
    }

    impl crate::Flush for MockLine {
        fn flush(&mut self) -> Result<(), Error> {
            self.state = 0;
            self.flushed = true;
            Ok(())
        }
    }

    impl crate::Poll for MockLine {
        fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
            self.poll_count += 1;
            if self.flushed {
                self.flushed = false;
                return Ok(core::task::Poll::Ready(()));
            }
            Ok(core::task::Poll::Pending)
        }
    }

    impl LineRoutine<usize, usize> for MockLine {}

    pub fn noop_line_wakers() -> crate::poll::Wakers {
        crate::poll::Wakers {
            input: noop_local_waker(),
            work: noop_context(),
            output: noop_local_waker(),
        }
    }

    #[test]
    fn poll_line_send_next_works() {
        let mut line = MockLine::new(noop_line_wakers());
        assert_eq!(line.try_send(2).unwrap(), Accept::Accepted);
        assert_eq!(line.next().unwrap(), Some(4));
    }

    #[test]
    fn poll_line_poll_increments_count() {
        let mut line = MockLine::new(noop_line_wakers());
        let mut cx = noop_context();

        assert_eq!(line.poll_count, 0);
        assert!(matches!(
            crate::Poll::poll(&mut line, &mut cx).unwrap(),
            core::task::Poll::Pending
        ));
        assert_eq!(line.poll_count, 1);
    }
}
