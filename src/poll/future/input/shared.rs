use super::Input;
use crate::error::Error;
use crate::fatal;
use crate::poll::future::waiters::Waiters;
use crate::poll::timer::Timer;
use crate::wake::{self, LocalWaker};
use alloc::collections::VecDeque;
use core::cell::{RefCell, RefMut};
use core::num::NonZeroUsize;

pub(super) struct Inner<T> {
    pub(super) buffer: VecDeque<Input<T>>,
    /// The Flush was read, so nothing more will come.
    pub(super) closed: bool,
    /// A send was refused; the next pop wakes Input.
    pub(super) refused: bool,
    /// Parked `recv`s.
    pub(super) waiters: Waiters,
}

/// The state both ends share. Only `inner` is a `RefCell`, never borrowed across a wake.
pub(super) struct Shared<T> {
    inner: RefCell<Inner<T>>,
    pub(super) bound: Option<NonZeroUsize>,
    /// Woken when a full queue gets room.
    pub(super) input: LocalWaker,
    /// What the future is polled with.
    pub(super) home: wake::Waker,
    /// For timeouts.
    pub(super) timer: Timer,
}

impl<T> Shared<T> {
    pub(super) fn new(
        input: LocalWaker,
        home: wake::Waker,
        timer: Timer,
        bound: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            inner: RefCell::new(Inner {
                buffer: VecDeque::new(),
                closed: false,
                refused: false,
                waiters: Waiters::default(),
            }),
            bound,
            input,
            home,
            timer,
        }
    }

    /// As [Self::new] left it, keeping the buffer's capacity.
    pub(super) fn reset(&mut self) {
        let Inner {
            buffer,
            closed,
            refused,
            waiters,
        } = self.inner.get_mut();
        buffer.clear();
        *closed = false;
        *refused = false;
        *waiters = Waiters::default();
    }

    pub(super) fn borrow(&self) -> Result<RefMut<'_, Inner<T>>, Error> {
        self.inner
            .try_borrow_mut()
            .map_err(|_| fatal!("input queue borrowed reentrantly"))
    }
}
