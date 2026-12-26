use super::{TimerKey, Timers};
use core::future::Future;
use core::pin::Pin;
use core::task::{Context, Poll};
use std::time::Instant;

/// A future that is ready once its deadline has passed. Dropping it calls off the timer, so a
/// future that ends early has nothing to clean up.
///
/// It wakes whoever polled it last, so a future around it just polls it every time.
pub(crate) struct Alarm {
    timers: Timers,
    deadline: Instant,
    /// Set by the first poll that has to wait.
    key: Option<TimerKey>,
}

impl Alarm {
    pub(super) fn new(timers: Timers, deadline: Instant) -> Self {
        Self {
            timers,
            deadline,
            key: None,
        }
    }
}

impl Future for Alarm {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        // The heap also fires a timer that is due exactly now. If we would still wait then, its wake
        // is spent and nobody wakes us again.
        if Instant::now() >= self.deadline {
            return Poll::Ready(());
        }
        match self.key {
            Some(key) => self.timers.retarget(key, cx.waker()),
            None => {
                let key = self.timers.register(cx.waker().clone(), self.deadline);
                self.key = Some(key);
            }
        }
        Poll::Pending
    }
}

impl Drop for Alarm {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.timers.cancel(key);
        }
    }
}
