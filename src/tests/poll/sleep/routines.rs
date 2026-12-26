//! The ways a routine can sleep without a combinator of its own: several sleeps in one async fn, and
//! a hand-written routine that keeps one.

use super::{SHORT, finishes, reports};
use crate::error::Error;
use crate::poll::{Context, LineRoutine, Wakers, sleep, try_join};
use crate::{Accept, Flush, Next, Poll, TrySend};
use core::future::Future;
use core::pin::Pin;
use core::task;
use std::sync::mpsc;
use std::time::Instant;

#[test]
fn every_sleep_of_a_node_has_its_own_timer() {
    let start = Instant::now();
    assert!(finishes(|_, _| async {
        try_join(sleep(SHORT * 2), sleep(SHORT)).await.map(drop)
    }));
    assert!(start.elapsed() >= SHORT * 2);
}

/// Reports once its sleep is over.
struct Sleeper {
    sleep: Option<Pin<Box<dyn Future<Output = Result<(), Error>>>>>,
    report: mpsc::Sender<()>,
}

impl TrySend<usize> for Sleeper {
    fn try_send(&mut self, _: usize) -> Result<Accept<usize>, Error> {
        Ok(Accept::Accepted)
    }
}

impl Next<usize> for Sleeper {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(None)
    }
}

impl Flush for Sleeper {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl Poll for Sleeper {
    fn poll(&mut self, cx: &mut Context) -> Result<task::Poll<()>, Error> {
        let mut std_cx = task::Context::from_waker(&cx.wake.sync);
        if let Some(sleep) = &mut self.sleep
            && let task::Poll::Ready(slept) = sleep.as_mut().poll(&mut std_cx)
        {
            slept?;
            self.sleep = None;
            self.report.send(()).unwrap();
        }
        Ok(task::Poll::Pending)
    }
}

impl LineRoutine<usize, usize> for Sleeper {}

#[test]
fn a_hand_written_routine_can_sleep() {
    let (report, finished) = mpsc::channel();
    let routine = move |_: Wakers| Sleeper {
        sleep: Some(Box::pin(sleep(SHORT))),
        report: report.clone(),
    };
    assert!(reports(routine, finished));
}
