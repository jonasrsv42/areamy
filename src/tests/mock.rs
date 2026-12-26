use crate::wake::LocalWaker;
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use alloc::task::Wake;
use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, Ordering};
use core::task::{Context, Poll, Waker};
use std::sync::Mutex;

/// A sync poll routine's output: each push wakes the Output phase (the poll routine contract).
pub(super) struct WakingOutput {
    out: VecDeque<usize>,
    output: LocalWaker,
}

impl WakingOutput {
    pub(super) fn new(output: LocalWaker) -> Self {
        Self {
            out: VecDeque::new(),
            output,
        }
    }

    pub(super) fn push(&mut self, item: usize) {
        self.out.push_back(item);
        self.output.wake();
    }

    pub(super) fn pop(&mut self) -> Option<usize> {
        self.out.pop_front()
    }
}

/// Polls a future with a waker of its own, and only when that one was woken, as `FuturesUnordered`
/// does with each of its futures. A future that wakes anyone else is never polled again.
pub(super) struct Branch<F> {
    future: Pin<Box<F>>,
    waker: Arc<BranchWaker>,
}

/// Woken, it marks its branch and passes the wake on to whoever polls the combinator.
struct BranchWaker {
    woken: AtomicBool,
    parent: Mutex<Waker>,
}

impl Wake for BranchWaker {
    fn wake(self: Arc<Self>) {
        self.woken.store(true, Ordering::SeqCst);
        self.parent.lock().unwrap().wake_by_ref();
    }
}

impl<F> Branch<F> {
    pub(super) fn new(future: F) -> Self {
        Self {
            future: Box::pin(future),
            waker: Arc::new(BranchWaker {
                woken: AtomicBool::new(true),
                parent: Mutex::new(Waker::noop().clone()),
            }),
        }
    }
}

impl<F: Future> Future for Branch<F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<F::Output> {
        self.waker.parent.lock().unwrap().clone_from(cx.waker());
        if !self.waker.woken.swap(false, Ordering::SeqCst) {
            return Poll::Pending;
        }
        let waker = Waker::from(self.waker.clone());
        self.future.as_mut().poll(&mut Context::from_waker(&waker))
    }
}
