//! Errors a routine returns: passed through, except `Closed`, which is a bug.

use crate::edge::sync::tests::join_within;
use crate::error::{Error, ErrorKind};
use crate::poll;
use crate::poll::{Context, Wakers};
use crate::wake::LocalWaker;
use crate::{Accept, Message, Pushable, Writes};
use crate::{closed, fatal};
use std::thread;

use super::mock::IoThread;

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

/// The error a poll thread ends with, after feeding a [Failing] one message. Its input stays open,
/// so that it can only end by the error.
fn ends_with(at: Call, fail: fn() -> Error) -> Result<Error, Error> {
    let mut thread = poll::Thread::<IoThread>::new();
    let node = thread
        .line(move |wakers: Wakers| Failing {
            work: wakers.work.wake.local,
            output: wakers.output,
            at,
            fail,
        })
        .input();
    let mut writer = node.writer()?;
    thread.add(node);
    writer.push(Message::Data(1))?;
    if at == Call::Flush {
        writer.push(Message::Flush("flush".into()))?;
    }
    let ended = join_within(thread::spawn(move || thread.run()));
    Ok(ended.unwrap_err())
}

#[test]
fn a_routines_error_ends_its_thread_unchanged() -> Result<(), Error> {
    for at in [Call::TrySend, Call::Next, Call::Flush, Call::Poll] {
        let error = ends_with(at, || fatal!("routine broke"))?;
        assert!(
            matches!(&error.kind, ErrorKind::Fatal(message) if message == "routine broke"),
            "{at:?}: {error}"
        );
    }
    Ok(())
}

/// The error names the routine, and still points to where it returned `Closed`. One test per call, so
/// that a hang names it too.
fn closed_is_fatal(at: Call) -> Result<(), Error> {
    let error = ends_with(at, || closed!())?;
    assert!(
        matches!(&error.kind, ErrorKind::Fatal(message) if message.contains("Failing")),
        "{at:?}: {error}"
    );
    assert!(error.location.file.ends_with("poll/errors.rs"), "{error}");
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
