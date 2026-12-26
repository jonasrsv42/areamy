//! Waiting on a timer through the real poll loop: a sleep, or the timeout of a send or a receive.
//!
//! Nothing but the timer wakes these nodes, so one that wakes the wrong waker leaves them stuck.

mod routines;
mod wakers;

use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::poll::future::{self, FutureRoutine, Sender};
use crate::poll::{self, LineRoutine, RoutineFactory, Wakers};
use crate::tests::support::{DEADLINE, deadline};
use crate::thread::Join;
use crate::{Closeable, Pushes, Writes};
use core::future::{Future, pending};
use core::num::NonZeroUsize;
use core::time::Duration;
use std::sync::mpsc;

crate::thread_id!(SleepThread);

const SHORT: Duration = Duration::from_millis(10);

/// Runs one node that gets no input and whose output nobody reads. True once it reports on
/// `finished`, false if it got stuck.
fn reports<F>(routine: F, finished: mpsc::Receiver<()>) -> bool
where
    F: RoutineFactory<'static, Wakers> + Send + 'static,
    F::Routine: LineRoutine<usize, usize> + 'static,
{
    let _deadline = deadline(DEADLINE);
    let mut thread = poll::Thread::<SleepThread>::new();
    let mut node = thread.line(routine).input().output();
    let mut writer = node.writer().unwrap();
    let output = Receiver::bounded(NonZeroUsize::MIN);
    node.pushes(&output).unwrap();
    thread.add(node);
    std::thread::scope(|s| {
        let handle = thread.start(s);
        let reported = finished.recv_timeout(DEADLINE / 2).is_ok();
        // Asserted after teardown, so a failure doesn't leave the poll thread running.
        writer.close().unwrap();
        assert!(matches!(handle.join(), Join::Ok));
        reported
    })
}

/// [reports] for an async routine that does nothing but `wait`.
fn finishes<Fut>(
    wait: impl Fn(future::Receiver<usize>, Sender<usize>) -> Fut + Send + 'static,
) -> bool
where
    Fut: Future<Output = Result<(), Error>> + 'static,
{
    let (report, finished) = mpsc::channel();
    let routine = move |input, output| {
        let (wait, report) = (wait(input, output), report.clone());
        async move {
            wait.await?;
            report.send(()).unwrap();
            pending().await
        }
    };
    reports(
        FutureRoutine::factory(routine).bounded(NonZeroUsize::MIN),
        finished,
    )
}
