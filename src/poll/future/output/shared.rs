use crate::error::Error;
use crate::fatal;
use crate::poll::future::waiters::Waiters;
use crate::poll::timer::Timers;
use crate::wake::{self, LocalWaker};
use alloc::collections::VecDeque;
use core::cell::{RefCell, RefMut};
use core::num::NonZeroUsize;

pub(super) struct Inner<T> {
    pub(super) buffer: VecDeque<T>,
    /// The node ran out of items, or has not looked yet, so the next send has to wake it. Otherwise
    /// a send can skip the wake. If the node stopped for another reason, like its budget or a full
    /// edge, it is woken anyway.
    pub(super) armed: bool,
    /// The futures that wait in `send`.
    pub(super) waiters: Waiters,
}

/// What the two sides share. Only `inner` is a `RefCell`, and we always release its borrow before
/// we wake anyone, since the waker may use the queue.
pub(super) struct Shared<T> {
    inner: RefCell<Inner<T>>,
    pub(super) bound: Option<NonZeroUsize>,
    /// Woken when there is something to take.
    pub(super) output: LocalWaker,
    /// What the future is polled with.
    pub(super) home: wake::Waker,
    /// For timeouts.
    pub(super) timers: Timers,
}

impl<T> Shared<T> {
    pub(super) fn new(
        output: LocalWaker,
        home: wake::Waker,
        timers: Timers,
        bound: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            inner: RefCell::new(Inner {
                buffer: VecDeque::new(),
                armed: true,
                waiters: Waiters::default(),
            }),
            bound,
            output,
            home,
            timers,
        }
    }

    pub(super) fn borrow(&self) -> Result<RefMut<'_, Inner<T>>, Error> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| fatal!("output queue borrowed reentrantly"))
    }
}
