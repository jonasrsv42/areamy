use crate::biunion::Inputs;
use crate::biunion::poll::routine::BiunionRoutine as PollBiunionRoutine;
use crate::edge::sync::tests::join_within;
use crate::error::Error;
use crate::graph::{Edge, Multiplicity, Out};
use crate::poll::{self, Context, Wakers};
use crate::sync::Receiver;
use crate::thread::{ThreadId, Threaded};
use crate::wake::LocalWaker;
use crate::{
    Accept, DefaultThread, Message, Pullable, Trackable, Workable, bifurcation, biunion, closed,
    reader,
};
use alloc::collections::VecDeque;
use std::thread;

pub type Signal = Trackable<&'static str>;
pub type Msg = Message<usize, Signal>;

crate::thread_id!(pub IoThread);

/// Routine holding input until flush; output only exists because of Flush.
pub struct Hold {
    pending: VecDeque<usize>,
    ready: VecDeque<usize>,
    flushed: bool,
    echo: bool,
}

impl Hold {
    pub fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            ready: VecDeque::new(),
            flushed: false,
            echo: false,
        }
    }

    /// Emits input immediately instead of holding it.
    pub fn echo() -> Self {
        Self {
            echo: true,
            ..Self::new()
        }
    }

    fn release(&mut self) {
        self.ready.extend(self.pending.drain(..));
        self.flushed = true;
    }

    fn poll_flushed(&mut self) -> core::task::Poll<()> {
        if self.flushed {
            self.flushed = false;
            return core::task::Poll::Ready(());
        }
        core::task::Poll::Pending
    }
}

impl crate::Send<usize> for Hold {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        if self.echo {
            self.ready.push_back(message);
        } else {
            self.pending.push_back(message);
        }
        Ok(())
    }
}

/// Unbounded: always accepts.
impl crate::TrySend<usize> for Hold {
    fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
        crate::Send::send(self, message)?;
        Ok(Accept::Accepted)
    }
}

impl crate::Next<usize> for Hold {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.ready.pop_front())
    }
}

impl crate::Flush for Hold {
    fn flush(&mut self) -> Result<(), Error> {
        self.release();
        Ok(())
    }
}

impl crate::Poll for Hold {
    fn poll(&mut self, _cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        Ok(self.poll_flushed())
    }
}

impl crate::LineRoutine<usize, usize> for Hold {}
impl crate::poll::LineRoutine<usize, usize> for Hold {}

pub fn hold(_: Wakers) -> Hold {
    Hold::new()
}

pub fn echo(_: Wakers) -> Hold {
    Hold::echo()
}

/// Polls needed to finish a flush in [Slow].
pub const SLOW: usize = 3;

/// Poll routine whose flush stays Pending for [SLOW] polls, waking itself.
pub struct Slow<R> {
    inner: R,
    remaining: usize,
}

impl<R> Slow<R> {
    pub fn new(inner: R) -> Self {
        Self {
            inner,
            remaining: 0,
        }
    }
}

impl<R, M> crate::Send<usize, M> for Slow<R>
where
    R: crate::Send<usize, M>,
    M: Multiplicity,
{
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.inner.send(message)
    }
}

impl<R, M> crate::TrySend<usize, M> for Slow<R>
where
    R: crate::TrySend<usize, M>,
    M: Multiplicity,
{
    fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
        self.inner.try_send(message)
    }
}

impl<R: crate::Next<usize>> crate::Next<usize> for Slow<R> {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.inner.next()
    }
}

impl<R: crate::Flush> crate::Flush for Slow<R> {
    fn flush(&mut self) -> Result<(), Error> {
        self.remaining = SLOW;
        self.inner.flush()
    }
}

impl<R: crate::Poll> crate::Poll for Slow<R> {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        if self.remaining > 0 {
            self.remaining -= 1;
            cx.wake.local.wake();
            return Ok(core::task::Poll::Pending);
        }
        self.inner.poll(cx)
    }
}

impl crate::poll::LineRoutine<usize, usize> for Slow<Hold> {}
impl PollBiunionRoutine<usize, usize, usize> for Slow<HoldBiunion> {}

pub fn slow_hold(_: Wakers) -> Slow<Hold> {
    Slow::new(Hold::new())
}

/// Right-side input is offset so the emitting side is visible.
pub const RIGHT: usize = 100;

pub struct HoldBiunion(Hold);

impl HoldBiunion {
    pub fn new() -> Self {
        Self(Hold::new())
    }
}

impl crate::Send<usize, biunion::Left> for HoldBiunion {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        crate::Send::send(&mut self.0, message)
    }
}

impl crate::Send<usize, biunion::Right> for HoldBiunion {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        crate::Send::send(&mut self.0, message + RIGHT)
    }
}

/// Unbounded: always accepts.
impl crate::TrySend<usize, biunion::Left> for HoldBiunion {
    fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
        crate::Send::<usize, biunion::Left>::send(self, message)?;
        Ok(Accept::Accepted)
    }
}

/// Unbounded: always accepts.
impl crate::TrySend<usize, biunion::Right> for HoldBiunion {
    fn try_send(&mut self, message: usize) -> Result<Accept<usize>, Error> {
        crate::Send::<usize, biunion::Right>::send(self, message)?;
        Ok(Accept::Accepted)
    }
}

impl crate::Next<usize> for HoldBiunion {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.0.next()
    }
}

impl crate::Flush for HoldBiunion {
    fn flush(&mut self) -> Result<(), Error> {
        self.0.flush()
    }
}

impl crate::Poll for HoldBiunion {
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        self.0.poll(cx)
    }
}

impl crate::BiunionRoutine<usize, usize, usize> for HoldBiunion {}
impl PollBiunionRoutine<usize, usize, usize> for HoldBiunion {}

pub fn hold_biunion(_: Wakers<Inputs<LocalWaker>>) -> HoldBiunion {
    HoldBiunion::new()
}

pub fn slow_hold_biunion(_: Wakers<Inputs<LocalWaker>>) -> Slow<HoldBiunion> {
    Slow::new(HoldBiunion::new())
}

pub struct HoldBifurcation {
    pending: VecDeque<usize>,
    left: VecDeque<usize>,
    right: VecDeque<usize>,
}

impl HoldBifurcation {
    pub fn new() -> Self {
        Self {
            pending: VecDeque::new(),
            left: VecDeque::new(),
            right: VecDeque::new(),
        }
    }
}

impl crate::Send<usize> for HoldBifurcation {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.pending.push_back(message);
        Ok(())
    }
}

impl crate::Next<usize, bifurcation::Left> for HoldBifurcation {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.left.pop_front())
    }
}

impl crate::Next<usize, bifurcation::Right> for HoldBifurcation {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.right.pop_front())
    }
}

impl crate::Flush for HoldBifurcation {
    fn flush(&mut self) -> Result<(), Error> {
        for value in self.pending.drain(..) {
            self.left.push_back(value);
            self.right.push_back(value + RIGHT);
        }
        Ok(())
    }
}

impl crate::BifurcationRoutine<usize, usize, usize> for HoldBifurcation {}

/// Scripted pull source: yields its messages, then Closed forever.
pub struct Script(VecDeque<Msg>);

impl Script {
    pub fn new(messages: Vec<Msg>) -> Self {
        Self(messages.into())
    }
}

impl Threaded for Script {
    type ThreadId = DefaultThread;
}

impl Edge<Out> for Script {
    type Message = Message<usize, Signal>;
}

impl Pullable for Script {
    fn pull(&mut self) -> Result<Msg, Error> {
        self.0.pop_front().ok_or_else(|| closed!())
    }
}

/// Run a workable until it reports Closed.
pub fn drive_work(workable: &mut (impl Workable + ?Sized)) -> Result<(), Error> {
    loop {
        match workable.work() {
            Ok(()) => continue,
            Err(e) if e.is_closed() => return Ok(()),
            Err(e) => return Err(e),
        }
    }
}

fn collect(mut next: impl FnMut() -> Result<Msg, Error>) -> Result<Vec<Msg>, Error> {
    let mut out = Vec::new();
    loop {
        match next() {
            Ok(msg) => out.push(msg),
            Err(e) if e.is_closed() => return Ok(out),
            Err(e) => return Err(e),
        }
    }
}

// Each helper below runs on its own thread under `join_within`: a close or wake regression
// fails the test within the timeout instead of hanging the suite.

/// Read until Closed, collecting what came out.
pub fn drain<R>(mut reader: R) -> Result<Vec<Msg>, Error>
where
    R: reader::Reader<Message = Message<usize, Signal>> + Send + 'static,
{
    join_within(thread::spawn(move || collect(|| reader.read())))
}

/// Read a raw edge until Closed, collecting what came out.
pub fn drain_edge(receiver: Receiver<Message<usize>>) -> Result<Vec<Msg>, Error> {
    join_within(thread::spawn(move || collect(|| receiver.read_front())))
}

/// Run a poll thread until its graph closes.
pub fn run_poll<ThreadIdType: ThreadId>(
    thread: poll::Thread<'static, ThreadIdType>,
) -> Result<(), Error> {
    join_within(thread::spawn(move || thread.run()))
}
