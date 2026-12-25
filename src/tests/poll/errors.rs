//! Errors a routine returns: passed through, except `Closed`, which is a bug.

use crate::error::{Error, ErrorKind};
use crate::poll;
use crate::poll::{Context, Wakers};
use crate::tests::support::{DEADLINE, deadline};
use crate::wake::LocalWaker;
use crate::work;
use crate::{Accept, DefaultThread, Message, Pushable, Pushes, Streams, ThreadBundle, Writes};
use crate::{closed, fatal};
use std::sync::mpsc;

use super::mock::{Double, IoThread};

#[derive(Clone, Copy, Debug, PartialEq)]
enum Call {
    TrySend,
    Next,
    Flush,
    Poll,
}

/// Fails the call `at` with the error `fail` makes. Data asks for a poll and a `next`, so that each
/// call is reached.
struct Failing {
    work: LocalWaker,
    output: LocalWaker,
    at: Call,
    fail: fn() -> Error,
}

impl Failing {
    fn reach(&self, call: Call) -> Result<(), Error> {
        if call == self.at {
            return Err((self.fail)());
        }
        Ok(())
    }
}

impl crate::TrySend<usize> for Failing {
    fn try_send(&mut self, _: usize) -> Result<Accept<usize>, Error> {
        self.reach(Call::TrySend)?;
        self.work.wake();
        self.output.wake();
        Ok(Accept::Accepted)
    }
}

impl crate::Next<usize> for Failing {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.reach(Call::Next)?;
        Ok(None)
    }
}

impl crate::Flush for Failing {
    fn flush(&mut self) -> Result<(), Error> {
        self.reach(Call::Flush)
    }
}

impl crate::Poll for Failing {
    fn poll(&mut self, _: &mut Context) -> Result<core::task::Poll<()>, Error> {
        self.reach(Call::Poll)?;
        Ok(core::task::Poll::Pending)
    }
}

impl poll::LineRoutine<usize, usize> for Failing {}

/// The kinds of the errors the threads end with, after feeding a [Failing] one message.
fn ends_with(at: Call, fail: fn() -> Error) -> Result<Vec<ErrorKind>, Error> {
    let mut writer_node = work::Line::of(Double::new());
    let mut writer = writer_node.writer()?;
    let mut async_thread = poll::Thread::<IoThread>::new();
    let node = async_thread
        .line(move |wakers: Wakers| Failing {
            work: wakers.work.wake.local,
            output: wakers.output,
            at,
            fail,
        })
        .input();
    writer_node.pushes(&node)?;
    async_thread.add(node);

    let (failed, on_failure) = mpsc::channel();
    let mut bundle = ThreadBundle::new();
    bundle
        .add(writer_node.stream::<DefaultThread>())
        .add(async_thread)
        .on_first_error(move |_| {
            let _ = failed.send(());
        });
    std::thread::scope(|s| {
        let handle = bundle.start(s);
        writer.push(Message::Data(1))?;
        if at == Call::Flush {
            writer.push(Message::Flush("flush".into()))?;
        }
        // Close only once the routine failed: closing first would end the node unpolled.
        let _ = on_failure.recv_timeout(DEADLINE / 2);
        drop(writer);
        let errors = handle.join().errors();
        Ok(errors.into_iter().map(|error| error.kind).collect())
    })
}

#[test]
fn a_routines_error_ends_its_thread_unchanged() -> Result<(), Error> {
    let _deadline = deadline(DEADLINE);
    let kinds = ends_with(Call::Poll, || fatal!("routine broke"))?;
    assert!(
        matches!(&kinds[..], [ErrorKind::Fatal(message)] if message == "routine broke"),
        "{kinds:?}"
    );
    Ok(())
}

/// One test per call, so that a hang names it too.
fn closed_is_fatal(at: Call) -> Result<(), Error> {
    let _deadline = deadline(DEADLINE);
    let kinds = ends_with(at, || closed!())?;
    assert!(
        matches!(&kinds[..], [ErrorKind::Fatal(message)] if message.contains("Failing")),
        "{at:?}: {kinds:?}"
    );
    Ok(())
}

#[test]
fn closed_from_try_send_is_fatal() -> Result<(), Error> {
    closed_is_fatal(Call::TrySend)
}

#[test]
fn closed_from_next_is_fatal() -> Result<(), Error> {
    closed_is_fatal(Call::Next)
}

#[test]
fn closed_from_flush_is_fatal() -> Result<(), Error> {
    closed_is_fatal(Call::Flush)
}

#[test]
fn closed_from_poll_is_fatal() -> Result<(), Error> {
    closed_is_fatal(Call::Poll)
}
