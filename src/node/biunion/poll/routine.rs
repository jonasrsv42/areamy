//! [`BiunionRoutine`] for poll biunion nodes — two typed inputs, one output.
//!
//! Same contract as [line's LineRoutine](crate::poll::LineRoutine)
//! but with two [routine::TrySend] impls dispatched via [Left](biunion::Left)
//! and [Right](biunion::Right) markers.
//!
//! See [line's routine docs](crate::node::line::poll::routine) for the full
//! contract (try_send, flush, poll, output waking).
//!
//! ## Per side
//!
//! Each side is its own Input phase holding its own refused message. After
//! [routine::Accept::Full] on a side, wake that side's Input
//! ([`wakers.input.left`](crate::poll::Wakers) / `right`) once it has
//! room. A routine with one budget for both sides wakes every side it refused.
//! Sides drain independently: one side holding never stops the other.

use crate::node::biunion::Inputs;
use crate::node::{biunion, routine};
use crate::poll::future::{FutureRoutine, Receiver, Sender};

#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a poll biunion routine from (`{LeftType}`, `{RightType}`) to `{OutType}`",
    note = "needs the supertraits of `poll::BiunionRoutine` and an explicit `impl poll::BiunionRoutine<{LeftType}, {RightType}, {OutType}> for {Self}`"
)]
pub trait BiunionRoutine<LeftType, RightType, OutType>:
    routine::TrySend<LeftType, biunion::Left>
    + routine::TrySend<RightType, biunion::Right>
    + routine::Next<OutType>
    + routine::Flush
    + routine::Poll
{
}

impl<LeftType, RightType, OutType, F, Fut> BiunionRoutine<LeftType, RightType, OutType>
    for FutureRoutine<Inputs<Receiver<LeftType>, Receiver<RightType>>, Sender<OutType>, F, Fut>
where
    Self: routine::TrySend<LeftType, biunion::Left>
        + routine::TrySend<RightType, biunion::Right>
        + routine::Flush
        + routine::Poll,
{
}

#[cfg(test)]
pub mod tests {
    use crate::Accept;
    use crate::biunion;
    use crate::biunion::Inputs;
    use crate::error::Error;
    use crate::poll::Context;
    use crate::poll::context::mock::noop_context;
    use crate::wake::LocalWaker;
    use crate::wake::mock::noop_local_waker;
    use alloc::collections::VecDeque;

    /// Mock biunion routine: left input doubled, right input tripled,
    /// both pushed to output. Tracks poll_count.
    pub struct MockBiunion {
        output: VecDeque<usize>,
        /// Output's waker, woken per output.
        waker: LocalWaker,
        pub poll_count: usize,
        flushed: bool,
    }

    impl MockBiunion {
        pub fn new(wakers: crate::poll::Wakers<Inputs<LocalWaker>>) -> Self {
            MockBiunion {
                output: VecDeque::new(),
                waker: wakers.output,
                poll_count: 0,
                flushed: false,
            }
        }
    }

    pub fn noop_biunion_wakers() -> crate::poll::Wakers<Inputs<LocalWaker>> {
        crate::poll::Wakers {
            input: Inputs {
                left: noop_local_waker(),
                right: noop_local_waker(),
            },
            work: noop_context(),
            output: noop_local_waker(),
        }
    }

    impl crate::TrySend<usize, biunion::Left> for MockBiunion {
        fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
            self.output.push_back(message * 2);
            self.waker.wake();
            Ok(Accept::Accepted)
        }
    }

    impl crate::TrySend<usize, biunion::Right> for MockBiunion {
        fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
            self.output.push_back(message * 3);
            self.waker.wake();
            Ok(Accept::Accepted)
        }
    }

    impl crate::Next<usize> for MockBiunion {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.output.pop_front())
        }
    }

    impl crate::Flush for MockBiunion {
        fn flush(&mut self) -> Result<(), Error> {
            self.flushed = true;
            Ok(())
        }
    }

    impl crate::Poll for MockBiunion {
        fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
            self.poll_count += 1;
            if self.flushed {
                self.flushed = false;
                return Ok(core::task::Poll::Ready(()));
            }
            Ok(core::task::Poll::Pending)
        }
    }

    impl super::BiunionRoutine<usize, usize, usize> for MockBiunion {}
}
