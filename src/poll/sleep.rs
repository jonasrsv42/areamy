//! Sleeping inside an async routine, without passing a timer around. A sleep belongs to the poll
//! thread that first polls it, so don't move it to another one after that.

use crate::error::Error;
use crate::poll::limit::deadline_after;
use crate::poll::thread::tls;
use crate::poll::timer::TimerGuard;

use core::future::Future;
use core::pin::Pin;
use core::task::Poll;
use core::time::Duration;
use std::time::Instant;

/// Wait for `duration`, counted from this call.
///
/// Only a poll thread can wake us up again, so anywhere else a sleep that has to wait errors
/// instead of hanging.
pub fn sleep(duration: Duration) -> SleepFut {
    SleepFut {
        deadline: deadline_after(duration),
        timer: None,
    }
}

/// [sleep] until an instant. This way we can keep a steady beat, since the time spent working in
/// between doesn't add up.
///
/// ```
/// # use areamy::{error::Error, poll::sleep_until};
/// # async fn beat(mut next: std::time::Instant, period: std::time::Duration) -> Result<(), Error> {
/// next += period;
/// sleep_until(next).await?;
/// # Ok(())
/// # }
/// ```
pub fn sleep_until(deadline: Instant) -> SleepFut {
    SleepFut {
        deadline,
        timer: None,
    }
}

/// A sleep in progress. Dropping it cancels the timer, so a sleep that lost a
/// [race](fn@crate::poll::race) doesn't wake anyone later.
pub struct SleepFut {
    deadline: Instant,
    /// Set by the first poll that has to wait.
    timer: Option<TimerGuard>,
}

impl Future for SleepFut {
    type Output = Result<(), Error>;

    fn poll(self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();

        if Instant::now() >= this.deadline {
            // Dropping the guard cancels the timer. Usually it has fired already and this does
            // nothing, but another wake can get us here before it does.
            this.timer = None;
            return Poll::Ready(Ok(()));
        }

        match &mut this.timer {
            Some(guard) => {
                // One poll thread runs inside another, and the sleep was moved between them. The
                // timers it is in don't fire while we run, so it could hang. That is a bug in the
                // caller which shows up every time, so it's enough that debug builds catch it.
                // Outside of a poll thread we can't tell.
                #[cfg(debug_assertions)]
                if tls::current_same_thread(guard.timer()) == Some(false) {
                    return Poll::Ready(Err(crate::fatal!(
                        "poll::sleep(..) moved to another poll thread after first poll"
                    )));
                }
                guard.wake_through(cx.waker());
            }
            None => {
                let Some(current) = tls::current() else {
                    return Poll::Ready(Err(crate::fatal!(
                        "poll::sleep(..) awaited outside an areamy poll thread"
                    )));
                };
                this.timer = Some(current.arm_for(cx.waker(), this.deadline));
            }
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::scheduler::Scheduler;
    use crate::poll::thread::tls::ThreadLocalGuard;
    use crate::poll::timer::Timer;
    use crate::poll::timer::mock::noop_timer;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::wake::mock::counting_waker;
    use core::sync::atomic::Ordering;
    use core::task::{Context, Waker};
    use std::thread;

    fn poll_once(fut: &mut SleepFut) -> Poll<Result<(), Error>> {
        poll_with(fut, Waker::noop())
    }

    fn poll_with(fut: &mut SleepFut, waker: &Waker) -> Poll<Result<(), Error>> {
        let mut cx = Context::from_waker(waker);
        Pin::new(fut).poll(&mut cx)
    }

    #[test]
    fn zero_sleep_is_ready_immediately() {
        // Deadline == now at construction; no TLS needed on the
        // expired path.
        let mut fut = sleep(Duration::ZERO);
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Ok(()))));
    }

    #[test]
    fn pending_sleep_outside_runtime_errors() {
        let mut fut = sleep(Duration::from_secs(60));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Err(_))));
    }

    #[test]
    fn mock_timer_arms_real_timer() {
        // A mock timer has a heap of its own: a sleep under a mock
        // frame arms it and parks.
        let mut fut = sleep(Duration::from_secs(60));
        let _guard = ThreadLocalGuard::set(noop_timer());
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }

    #[test]
    fn sleep_arms_and_wakes_owning_node() {
        let _deadline = deadline(DEADLINE);
        let (mut consumer, local, _, _) = Scheduler::started(8);
        let cx = local.context(7);

        let mut fut = sleep(Duration::from_millis(20));
        {
            let _guard = ThreadLocalGuard::set(cx.timer);
            assert!(matches!(poll_with(&mut fut, &cx.wake.sync), Poll::Pending));
        }

        // The deadline wakes node 7 (the frame that first polled),
        // and the woken poll resolves.
        let start = Instant::now();
        assert_eq!(consumer.next(), 7);
        assert!(start.elapsed() >= Duration::from_millis(15));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Ok(()))));
    }

    #[test]
    fn dropped_sleep_cancels_its_deadline() {
        // Initialized: before init a fired timer would push nothing either.
        let (mut consumer, local, _, _) = Scheduler::started(8);
        let timer = local.context(7).timer;

        let mut fut = sleep(Duration::from_millis(20));
        {
            let _guard = ThreadLocalGuard::set(timer);
            assert!(matches!(poll_once(&mut fut), Poll::Pending));
        }
        drop(fut);

        // Past the (cancelled) deadline: without the drop-cancel, node 7
        // would be woken.
        thread::sleep(Duration::from_millis(40));
        assert!(consumer.woken().is_empty());
    }

    #[test]
    fn nested_guard_shadows_and_restores() {
        // Donated-thread nesting (Thread::run inside a poll frame):
        // the inner guard shadows the outer timer only for its own
        // frame; sleeps capture whichever frame first polls them.
        let (_uninit, local) = Scheduler::new().local();
        let outer = local.context(1).timer;
        let inner = local.context(2).timer;

        let mut before = sleep(Duration::from_secs(60));
        let mut nested = sleep(Duration::from_secs(60));
        let mut after = sleep(Duration::from_secs(60));

        let _outer_guard = ThreadLocalGuard::set(outer.clone());
        assert!(matches!(poll_once(&mut before), Poll::Pending));
        {
            let _inner_guard = ThreadLocalGuard::set(inner.clone());
            assert!(matches!(poll_once(&mut nested), Poll::Pending));
        }
        // Inner frame exited — outer timer restored.
        assert!(matches!(poll_once(&mut after), Poll::Pending));

        let armed_on = |fut: &SleepFut, timer: &Timer| {
            fut.timer
                .as_ref()
                .is_some_and(|guard| guard.timer().same_target(timer))
        };
        assert!(armed_on(&before, &outer));
        assert!(armed_on(&nested, &inner));
        assert!(armed_on(&after, &outer));
    }

    #[test]
    fn same_frame_repoll_stays_pending() {
        let (_uninit, local) = Scheduler::new().local();
        let timer = local.context(1).timer;

        let mut fut = sleep(Duration::from_secs(60));
        // Spurious re-polls under the owning frame are the normal
        // case (any wake re-polls the whole future tree) — no false
        // moved-sleep error.
        let _guard = ThreadLocalGuard::set(timer);
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }

    #[test]
    fn a_sleep_wakes_whoever_polled_it_last() {
        let _deadline = deadline(DEADLINE);
        let (mut consumer, local, _, _) = Scheduler::started(3);
        let (branch, woken) = counting_waker();
        let polled = |fut: &mut SleepFut, id, waker: Option<&Waker>| {
            let cx = local.context(id);
            let _guard = ThreadLocalGuard::set(cx.timer);
            let waker = waker.unwrap_or(&cx.wake.sync);
            assert!(matches!(poll_with(fut, waker), Poll::Pending));
        };

        let mut into_branch = sleep(Duration::from_millis(100));
        polled(&mut into_branch, 1, None);
        polled(&mut into_branch, 1, Some(&branch.sync));
        let mut to_node = sleep(Duration::from_millis(110));
        polled(&mut to_node, 1, Some(&branch.sync));
        polled(&mut to_node, 2, None);

        // Node 1 is never woken.
        assert_eq!(consumer.next(), 2);
        assert_eq!(woken.load(Ordering::SeqCst), 1);
        assert!(consumer.woken().is_empty());
    }

    #[test]
    #[cfg(debug_assertions)]
    fn a_sleep_moved_to_a_nested_poll_thread_errors() {
        let (_outer, outer) = Scheduler::new().local();
        let (_inner, inner) = Scheduler::new().local();

        let mut fut = sleep(Duration::from_secs(60));
        let _outer_guard = ThreadLocalGuard::set(outer.context(1).timer);
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        let _inner_guard = ThreadLocalGuard::set(inner.context(1).timer);
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Err(_))));
    }
}
