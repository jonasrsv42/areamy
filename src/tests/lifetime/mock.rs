//! Shared mock routines + thread markers for the lifetime test module.
//!
//! Most routines hold a non-`'static` borrow (`&'a usize`) — what makes
//! it interesting is that the borrow is held by a graph node and must
//! flow through the entire cascade (routine → node → thread → bundle).
//! The last ones borrow nothing themselves: their messages do.

use crate::Accept;
use crate::biunion::poll::routine::BiunionRoutine as PollBiunionRoutine;
use crate::error::Error;
use crate::graph::Schedule;
use crate::graph::TryPush;
use crate::graph::marker::Connection;
use crate::poll::Context;
use crate::poll::DynSink;
use crate::tests::mock::WakingOutput;
use crate::wake;
use crate::{
    BifurcationRoutine, BiunionRoutine, Closeable, LineRoutine, Message, Outlet, Trackable,
    TryPushable, bifurcation, biunion,
};
use alloc::collections::VecDeque;

// ---- Thread markers -------------------------------------------------------

crate::thread_id!(pub(super) LifetimeThread, pub(super) LifetimePollThread);

// ============================================================
// Borrowing line routine (sync + pull)
// ============================================================

/// Line routine that holds a borrowed config (&'a usize) and scales
/// each value by it. Used by line × Workable and line × Pullable.
pub(super) struct BorrowingLine<'a> {
    multiplier: &'a usize,
    out: VecDeque<usize>,
}

impl<'a> BorrowingLine<'a> {
    pub(super) fn new(multiplier: &'a usize) -> Self {
        Self {
            multiplier,
            out: VecDeque::new(),
        }
    }
}

impl<'a> crate::Send<usize> for BorrowingLine<'a> {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.out.push_back(message * *self.multiplier);
        Ok(())
    }
}

impl<'a> crate::Next<usize> for BorrowingLine<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.out.pop_front())
    }
}

impl<'a> crate::Flush for BorrowingLine<'a> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> LineRoutine<usize, usize> for BorrowingLine<'a> {}

// ============================================================
// Borrowing line routine (poll variant — also implements Poll)
// ============================================================

/// Poll line routine.
pub(super) struct PollBorrowingLine<'a> {
    pub(super) multiplier: &'a usize,
    pub(super) output: WakingOutput,
}

impl<'a> crate::TrySend<usize> for PollBorrowingLine<'a> {
    fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
        self.output.push(message * *self.multiplier);
        Ok(Accept::Accepted)
    }
}

impl<'a> crate::Next<usize> for PollBorrowingLine<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop())
    }
}

impl<'a> crate::Flush for PollBorrowingLine<'a> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> crate::Poll for PollBorrowingLine<'a> {
    fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        Ok(core::task::Poll::Pending)
    }
}

impl<'a> crate::poll::LineRoutine<usize, usize> for PollBorrowingLine<'a> {}

// ============================================================
// Borrowing biunion routine (sync)
// ============================================================

pub(super) struct BorrowingBiunion<'a> {
    pub(super) bias: &'a usize,
    pub(super) out: VecDeque<usize>,
}

impl<'a> crate::Send<usize, biunion::Left> for BorrowingBiunion<'a> {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.out.push_back(message + *self.bias);
        Ok(())
    }
}

impl<'a> crate::Send<usize, biunion::Right> for BorrowingBiunion<'a> {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.out.push_back(message * *self.bias);
        Ok(())
    }
}

impl<'a> crate::Next<usize> for BorrowingBiunion<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.out.pop_front())
    }
}

impl<'a> crate::Flush for BorrowingBiunion<'a> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> BiunionRoutine<usize, usize, usize> for BorrowingBiunion<'a> {}

// ============================================================
// Borrowing biunion routine (poll)
// ============================================================

/// Poll biunion routine.
pub(super) struct PollBorrowingBiunion<'a> {
    pub(super) bias: &'a usize,
    pub(super) output: WakingOutput,
}

impl<'a> crate::TrySend<usize, biunion::Left> for PollBorrowingBiunion<'a> {
    fn try_send(&mut self, m: usize) -> Result<Accept<usize>, Error> {
        self.output.push(m + *self.bias);
        Ok(Accept::Accepted)
    }
}

impl<'a> crate::TrySend<usize, biunion::Right> for PollBorrowingBiunion<'a> {
    fn try_send(&mut self, m: usize) -> Result<Accept<usize>, Error> {
        self.output.push(m * *self.bias);
        Ok(Accept::Accepted)
    }
}

impl<'a> crate::Next<usize> for PollBorrowingBiunion<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop())
    }
}

impl<'a> crate::Flush for PollBorrowingBiunion<'a> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> crate::Poll for PollBorrowingBiunion<'a> {
    fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        Ok(core::task::Poll::Pending)
    }
}

impl<'a> PollBiunionRoutine<usize, usize, usize> for PollBorrowingBiunion<'a> {}

// ============================================================
// Borrowing bifurcation routine (sync)
// ============================================================

pub(super) struct BorrowingBifurcation<'a> {
    pub(super) threshold: &'a usize,
    pub(super) left: VecDeque<usize>,
    pub(super) right: VecDeque<usize>,
}

impl<'a> crate::Send<usize> for BorrowingBifurcation<'a> {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        if message > *self.threshold {
            self.right.push_back(message);
        } else {
            self.left.push_back(message);
        }
        Ok(())
    }
}

impl<'a> crate::Next<usize, bifurcation::Left> for BorrowingBifurcation<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.left.pop_front())
    }
}

impl<'a> crate::Next<usize, bifurcation::Right> for BorrowingBifurcation<'a> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.right.pop_front())
    }
}

impl<'a> crate::Flush for BorrowingBifurcation<'a> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> BifurcationRoutine<usize, usize, usize> for BorrowingBifurcation<'a> {}

// ============================================================
// Borrowed Sink (for poll output Fanout<Box<dyn ... + 'params>>)
// ============================================================

/// Sink that holds a non-`'static` borrow. Used by the poll output
/// sink test to verify `OutputKind::Output<'params>` and its `Add` impl really
/// accept non-`'static` sinks.
pub(super) struct BorrowingSink<'a> {
    pub(super) _config: &'a usize,
    pub(super) forward: Box<DynSink<'static, Message<usize>>>,
}

impl<'a> Connection for BorrowingSink<'a> {}

impl<'a> Schedule for BorrowingSink<'a> {
    fn schedule(&mut self, waker: wake::Waker) {
        self.forward.schedule(waker);
    }
}

impl<'a> Outlet for BorrowingSink<'a> {
    type Message = Message<usize, Trackable<&'static str>>;
}

impl<'a> TryPushable for BorrowingSink<'a> {
    fn try_push(
        &mut self,
        msg: Message<usize, Trackable<&'static str>>,
    ) -> Result<TryPush<Message<usize, Trackable<&'static str>>>, Error> {
        self.forward.try_push(msg)
    }
}

impl<'a> Closeable for BorrowingSink<'a> {
    fn close(&mut self) -> Result<(), Error> {
        self.forward.close()
    }
}

/// Erase [`BorrowingSink<'a>`] to `Box<dyn Sink + 'a>`. Hides the
/// object-lifetime default that would otherwise force the coercion to
/// `'static` at the call site.
pub(super) fn box_borrowing_sink<'a>(s: BorrowingSink<'a>) -> Box<DynSink<'a, Message<usize>>> {
    Box::new(s)
}

// ============================================================
// Routines whose messages borrow (sync)
// ============================================================

/// Trims each `&str`: the output is a slice of the input's text.
#[derive(Default)]
pub(super) struct Trim<'a>(VecDeque<&'a str>);

impl<'a> crate::Send<&'a str> for Trim<'a> {
    fn send(&mut self, message: &'a str) -> Result<(), Error> {
        self.0.push_back(message.trim());
        Ok(())
    }
}

impl<'a> crate::Next<&'a str> for Trim<'a> {
    fn next(&mut self) -> Result<Option<&'a str>, Error> {
        Ok(self.0.pop_front())
    }
}

impl crate::Flush for Trim<'_> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> LineRoutine<&'a str, &'a str> for Trim<'a> {}

/// Splits `key=value` at the first `=`: the trimmed key goes left, the value right.
#[derive(Default)]
pub(super) struct SplitKey<'a> {
    left: VecDeque<&'a str>,
    right: VecDeque<&'a str>,
}

impl<'a> crate::Send<&'a str> for SplitKey<'a> {
    fn send(&mut self, message: &'a str) -> Result<(), Error> {
        let (key, value) = message
            .split_once('=')
            .ok_or_else(|| crate::fatal!("no key in {message}"))?;
        self.left.push_back(key.trim());
        self.right.push_back(value.trim());
        Ok(())
    }
}

impl<'a> crate::Next<&'a str, bifurcation::Left> for SplitKey<'a> {
    fn next(&mut self) -> Result<Option<&'a str>, Error> {
        Ok(self.left.pop_front())
    }
}

impl<'a> crate::Next<&'a str, bifurcation::Right> for SplitKey<'a> {
    fn next(&mut self) -> Result<Option<&'a str>, Error> {
        Ok(self.right.pop_front())
    }
}

impl crate::Flush for SplitKey<'_> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> BifurcationRoutine<&'a str, &'a str, &'a str> for SplitKey<'a> {}

/// Passes both sides on unchanged.
#[derive(Default)]
pub(super) struct Merge<'a>(VecDeque<&'a str>);

impl<'a> crate::Send<&'a str, biunion::Left> for Merge<'a> {
    fn send(&mut self, message: &'a str) -> Result<(), Error> {
        self.0.push_back(message);
        Ok(())
    }
}

impl<'a> crate::Send<&'a str, biunion::Right> for Merge<'a> {
    fn send(&mut self, message: &'a str) -> Result<(), Error> {
        self.0.push_back(message);
        Ok(())
    }
}

impl<'a> crate::Next<&'a str> for Merge<'a> {
    fn next(&mut self) -> Result<Option<&'a str>, Error> {
        Ok(self.0.pop_front())
    }
}

impl crate::Flush for Merge<'_> {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<'a> BiunionRoutine<&'a str, &'a str, &'a str> for Merge<'a> {}

/// A signal that borrows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Cue<'a>(pub(super) &'a str);

impl crate::Origin for Cue<'_> {}
