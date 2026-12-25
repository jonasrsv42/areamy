use crate::poll::limit::deadline_after;
use crate::poll::timer::{Timer, TimerGuard};
use core::task::{Poll, Waker};
use core::time::Duration;
use std::time::Instant;

/// A time limit on a wait. When it runs out the [Timer] wakes the future, so that the wait can end.
pub(crate) struct Deadline {
    /// Counted from the call, so a late first poll doesn't make the wait longer.
    at: Instant,
    /// Set by the first poll that has to wait. Dropping it cancels the timer.
    armed: Option<TimerGuard>,
}

impl Deadline {
    pub(crate) fn after(timeout: Duration) -> Self {
        Self {
            at: deadline_after(timeout),
            armed: None,
        }
    }

    /// Give it what one poll of the wait returned. We get `None` if time ran out first. If both
    /// have happened the wait wins. `waker` is the one of that poll.
    pub(crate) fn poll<R>(
        &mut self,
        wait: Poll<R>,
        waker: &Waker,
        timer: &Timer,
    ) -> Poll<Option<R>> {
        let poll = match wait {
            Poll::Ready(result) => Poll::Ready(Some(result)),
            Poll::Pending if Instant::now() >= self.at => Poll::Ready(None),
            Poll::Pending => Poll::Pending,
        };
        match &poll {
            // The wait is over, so let go of the timer now. If it has fired this does nothing.
            Poll::Ready(_) => self.armed = None,
            Poll::Pending => match &mut self.armed {
                Some(guard) => guard.wake_through(waker),
                None => self.armed = Some(timer.arm_for(waker, self.at)),
            },
        }
        poll
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::timer::Timers;
    use crate::poll::timer::mock::noop_timer as timer;
    use crate::wake::mock::counting_waker;
    use core::sync::atomic::Ordering;

    fn expired() -> Deadline {
        Deadline {
            at: Instant::now() - Duration::from_millis(50),
            armed: None,
        }
    }

    #[test]
    fn duration_max_saturates() {
        // Duration::MAX as "never" must not panic on Instant overflow.
        let mut deadline = Deadline::after(Duration::MAX);
        assert!(
            deadline
                .poll(Poll::<()>::Pending, Waker::noop(), &timer())
                .is_pending()
        );
    }

    #[test]
    fn a_pending_wait_arms_the_timer_once() {
        let timer = timer();
        let mut deadline = Deadline::after(Duration::from_secs(60));
        assert!(
            deadline
                .poll(Poll::<()>::Pending, Waker::noop(), &timer)
                .is_pending()
        );
        let key = deadline.armed.as_ref().map(TimerGuard::key);
        assert!(key.is_some());
        assert!(
            deadline
                .poll(Poll::<()>::Pending, Waker::noop(), &timer)
                .is_pending()
        );
        assert_eq!(deadline.armed.as_ref().map(TimerGuard::key), key);
    }

    #[test]
    fn running_out_wakes_the_last_waker() {
        let timers = Timers::new();
        let timer = Timer::new(0, Waker::noop().clone(), &timers);
        let (first, first_woken) = counting_waker();
        let (last, last_woken) = counting_waker();
        let mut deadline = Deadline::after(Duration::from_secs(60));
        for waker in [&first.sync, &last.sync] {
            assert!(
                deadline
                    .poll(Poll::<()>::Pending, waker, &timer)
                    .is_pending()
            );
        }
        timers.expire_by(deadline.at, |_| {});
        assert_eq!(first_woken.load(Ordering::SeqCst), 0);
        assert_eq!(last_woken.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn resolving_releases_the_timer() {
        let timer = timer();
        let mut deadline = Deadline::after(Duration::from_secs(60));
        assert!(
            deadline
                .poll(Poll::<()>::Pending, Waker::noop(), &timer)
                .is_pending()
        );
        assert_eq!(
            deadline.poll(Poll::Ready(7), Waker::noop(), &timer),
            Poll::Ready(Some(7))
        );
        assert!(deadline.armed.is_none());
    }

    #[test]
    fn an_expired_deadline_ends_a_pending_wait() {
        let mut deadline = expired();
        assert_eq!(
            deadline.poll(Poll::<()>::Pending, Waker::noop(), &timer()),
            Poll::Ready(None)
        );
        assert!(deadline.armed.is_none());
    }

    #[test]
    fn a_resolved_wait_beats_an_expired_deadline() {
        let mut deadline = expired();
        assert_eq!(
            deadline.poll(Poll::Ready(9), Waker::noop(), &timer()),
            Poll::Ready(Some(9))
        );
    }
}
