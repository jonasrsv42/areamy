//! [`LineRoutine`] is the poll/async counterpart of
//! [LineRoutine](crate::node::line::routine::LineRoutine) (sync).
//!
//! Prefer [FutureRoutine] over raw impls —
//! it enforces all contracts below by construction.
//!
//! The two-input [BiunionRoutine](crate::poll::BiunionRoutine) follows the same contract, per
//! side.
//!
//! Unlike the sync [LineRoutine](crate::node::line::routine::LineRoutine), does NOT require
//! [std::marker::Send]. Async routines are created on the async thread via
//! [RoutineFactory](crate::poll::RoutineFactory) and never cross
//! threads. This allows routines to hold non-Send types like `Rc<RefCell<_>>`
//! for zero-cost shared state with their futures.
//!
//! The factory receives a [LocalWaker](crate::wake::LocalWaker)
//! for the Output phase. Routines MUST use this to wake Output when they
//! produce data (as the [output queue](crate::poll::future::output) does).
//!
//! ## [routine::TrySend] contract
//!
//! [routine::TrySend::try_send] never blocks. A full routine returns
//! [routine::Accept::Full] with the message and MUST wake the Input phase
//! ([Wakers::input](crate::poll::Wakers)) once room frees (e.g. in
//! [routine::Next] or [routine::Poll]). Wake once per refusal, after room frees;
//! waking while still full just burns a poll. The node retries the held message
//! before taking anything else. A routine that never refuses never wakes Input.
//!
//! Refuse with nothing accepted only if something other than input will free
//! room, otherwise the wake never comes. [routine::Flush] cannot refuse: it may
//! arrive while full and must be absorbed, overshooting the bound if need be.
//!
//! If the routine needs async processing to handle data received
//! via [routine::TrySend], it MUST arrange for [routine::Poll] to be woken
//! (e.g. via a waker stored during a previous [routine::Poll] call).
//! Failing to do so will deadlock — [routine::Poll] is not automatically
//! invoked after [routine::TrySend].
//!
//! Routines that produce output synchronously in [routine::TrySend]
//! do not need to wake [routine::Poll].
//!
//! [FutureRoutine] handles this via its
//! [input queue](crate::poll::future::input): a send wakes a parked `recv`.
//!
//! ## [routine::Next] contract
//!
//! The node's Output phase calls [routine::Next] to drain output. Output
//! is NOT polled automatically — the routine MUST wake the Output phase
//! when it produces data, through its [LocalWaker](crate::wake::LocalWaker), as the
//! [output queue](crate::poll::future::output) does. `next` returns data, not readiness (that
//! would be a second protocol), and the node doesn't wake Work per pull (spurious polls): a
//! routine bounding its output wakes whatever waits on the room `next` freed.
//!
//! ## [routine::Poll] contract
//!
//! [routine::Poll::poll] receives the node's [Context](crate::poll::Context):
//! its wakers and its timer.
//!
//! - [core::task::Poll::Pending] — async work in progress.
//! - [core::task::Poll::Ready] — routine finished processing after
//!   [routine::Flush].
//!
//! After [routine::Flush], [routine::Poll] is invoked once. If the routine
//! returns Ready, the flush is complete. If it returns Pending, the
//! runtime will NOT wake the routine again — the routine must arrange
//! for itself to be woken (e.g. by handing its waker to an I/O source,
//! timer, or interrupt that will fire). The node will be waiting for
//! a Ready signal to eventually arrive. Failure to wake itself leads
//! to deadlock.
//!
//! Returning Ready outside of a flush is a fatal error.
//!
//! Returning [crate::error::ErrorKind::Closed] is a fatal error.
//!
//! ## TL;DR
//!
//! - Output data? Wake Output via the factory's [LocalWaker](crate::wake::LocalWaker). Output is NOT polled automatically.
//! - Full? Return [routine::Accept::Full] and wake Input once there is room.
//! - Need async work after [routine::TrySend]? Wake Work (e.g. via the [input queue](crate::poll::future::input)).
//! - After [routine::Flush], return [core::task::Poll::Ready] from [routine::Poll] (immediately or eventually). Deadlock otherwise.
//! - Never return [core::task::Poll::Ready] outside flush. Fatal error.
//! - Never return [crate::error::ErrorKind::Closed] from [routine::Poll]. Fatal error — the routine does not manage its own lifecycle.
//!
//! Think this is too many rules? Just use [FutureRoutine] — it handles all of it for you.

use crate::node::routine;
use crate::poll::future::{FutureRoutine, Receiver, Sender};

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
    Self: routine::TrySend<InType> + routine::Flush + routine::Poll,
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
