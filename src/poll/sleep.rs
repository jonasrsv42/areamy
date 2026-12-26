//! Sleeping inside an async routine, without passing its timers around.

use crate::error::Error;
use crate::poll::limit::deadline_after;
use crate::poll::thread::tls;

use core::future::Future;
use core::time::Duration;
use std::time::Instant;

/// Wait for `duration`, counted from this call. Dropping it cancels the timer, so a sleep that lost
/// a [race](fn@crate::poll::race) doesn't wake anyone later.
///
/// Only a poll thread can wake us up again, so anywhere else it errors instead of hanging.
///
/// To poll it by hand we have to pin it first, and stop once it is ready since another poll panics.
pub fn sleep(duration: Duration) -> impl Future<Output = Result<(), Error>> {
    // An async fn would only read the clock at the first poll.
    sleep_until(deadline_after(duration))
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
pub async fn sleep_until(deadline: Instant) -> Result<(), Error> {
    let alarm = tls::current()
        .ok_or_else(|| crate::fatal!("poll::sleep(..) awaited outside an areamy poll thread"))?
        .alarm(deadline);
    alarm.await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::poll::thread::tls::ThreadLocalGuard;
    use crate::poll::timer::Timers;
    use core::pin::Pin;
    use core::task::{Context, Poll, Waker};

    fn poll_once<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
        fut.as_mut().poll(&mut Context::from_waker(Waker::noop()))
    }

    #[test]
    fn a_sleep_outside_a_poll_thread_errors_also_when_due() {
        for duration in [Duration::ZERO, Duration::from_secs(60)] {
            let mut fut = Box::pin(sleep(duration));
            assert!(matches!(poll_once(&mut fut), Poll::Ready(Err(_))));
        }
    }

    #[test]
    fn a_sleep_counts_from_the_call_and_cancels_on_drop() {
        let timers = Timers::new();
        let _guard = ThreadLocalGuard::set(timers.clone());
        let wait = Duration::from_secs(60);
        let before = Instant::now();
        let mut fut = Box::pin(sleep(wait));
        let called = Instant::now();
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        assert!((before + wait..=called + wait).contains(&timers.earliest().unwrap()));
        drop(fut);
        assert_eq!(timers.earliest(), None);
    }

    #[test]
    fn a_sleep_of_duration_max_waits() {
        let _guard = ThreadLocalGuard::set(Timers::new());
        assert!(poll_once(&mut Box::pin(sleep(Duration::MAX))).is_pending());
    }
}
