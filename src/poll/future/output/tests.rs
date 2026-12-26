use super::{Receiver, Sender, channel};
use crate::node::routine::Accept;
use crate::poll;
use crate::poll::timer::Timers;
use crate::wake::mock::{
    counting_local_waker, counting_waker, local_waker, noop_local_waker, noop_waker,
};
use crate::wake::{self, LocalWaker};
use alloc::rc::Rc;
use core::cell::Cell;
use core::future::Future;
use core::num::NonZeroUsize;
use core::pin::Pin;
use core::sync::atomic::Ordering;
use core::task::Waker;
use core::task::{Context, Poll};
use core::time::Duration;
use std::time::Instant;

/// The routine's context, waking through `wake`; its timer's deadlines never fire.
fn home(wake: wake::Waker) -> poll::Context {
    poll::Context {
        wake,
        timers: Timers::new(),
    }
}

fn unbounded(output: LocalWaker) -> (Sender<usize>, Receiver<usize>) {
    channel(output, home(noop_waker()), None)
}

fn bounded(output: LocalWaker, bound: usize) -> (Sender<usize>, Receiver<usize>) {
    channel(output, home(noop_waker()), NonZeroUsize::new(bound))
}

fn homed(wake: wake::Waker, bound: usize) -> (Sender<usize>, Receiver<usize>) {
    channel(noop_local_waker(), home(wake), NonZeroUsize::new(bound))
}

fn poll_with<F: Future + Unpin>(fut: &mut F, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    Pin::new(fut).poll(&mut cx)
}

fn sent(sender: &Sender<usize>, item: usize) {
    assert!(matches!(
        poll_with(&mut sender.send(item), Waker::noop()),
        Poll::Ready(Ok(()))
    ));
}

/// The receiver, shared so a waker can reach it.
type Shared = Rc<Cell<Option<Rc<Receiver<usize>>>>>;

/// A waker popping the receiver in `slot`, as a same-thread wake may re-enter the queue; counts
/// the pops that didn't fail.
fn popping(slot: &Shared) -> (LocalWaker, Rc<Cell<usize>>) {
    let popped = Rc::new(Cell::new(0));
    let (slot, count) = (slot.clone(), popped.clone());
    let waker = local_waker(move || {
        if let Some(receiver) = slot.take() {
            if receiver.pop().is_ok() {
                count.set(count.get() + 1);
            }
            slot.set(Some(receiver));
        }
    });
    (waker, popped)
}

// ---- bound ----

#[test]
fn send_waits_exactly_at_the_bound() {
    let (sender, receiver) = bounded(noop_local_waker(), 2);
    sent(&sender, 1);
    sent(&sender, 2);
    let mut fut = sender.send(3);
    assert!(poll_with(&mut fut, Waker::noop()).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert!(poll_with(&mut fut, Waker::noop()).is_ready());
    assert_eq!(receiver.pop().unwrap(), Some(2));
    assert_eq!(receiver.pop().unwrap(), Some(3));
    assert_eq!(receiver.pop().unwrap(), None);
}

#[test]
fn unbounded_never_waits() {
    let (sender, receiver) = unbounded(noop_local_waker());
    for item in 0..1000 {
        sent(&sender, item);
    }
    assert_eq!(receiver.pop().unwrap(), Some(0));
}

#[test]
fn a_dropped_waiting_send_queues_nothing() {
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    sent(&sender, 1);
    {
        let mut fut = sender.send(2);
        assert!(poll_with(&mut fut, Waker::noop()).is_pending());
    }
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(receiver.pop().unwrap(), None);
}

#[test]
fn a_send_that_is_never_polled_queues_nothing() {
    let (sender, receiver) = unbounded(noop_local_waker());
    drop(sender.send(1));
    assert_eq!(receiver.pop().unwrap(), None);
}

#[test]
fn a_resolved_send_errors_rather_than_parks() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    let mut fut = sender.send(1);
    assert!(poll_with(&mut fut, &foreign.sync).is_ready());
    assert!(matches!(
        poll_with(&mut fut, &foreign.sync),
        Poll::Ready(Err(_))
    ));
    // Nothing parked: the pop wakes nobody.
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(count.load(Ordering::SeqCst), 0);
}

// ---- waking the future ----

#[test]
fn a_pop_wakes_a_waiting_home_send_locally() {
    let (sync, sync_count) = counting_waker();
    let (local, local_count) = counting_local_waker();
    let cx_waker = sync.sync.clone();
    let (sender, receiver) = homed(
        wake::Waker {
            sync: sync.sync,
            local,
        },
        1,
    );
    sent(&sender, 1);
    let mut fut = sender.send(2);
    assert!(poll_with(&mut fut, &cx_waker).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(local_count.get(), 1);
    assert_eq!(sync_count.load(Ordering::SeqCst), 0);
}

#[test]
fn one_pop_wakes_every_waiting_send() {
    let (first, first_count) = counting_waker();
    let (second, second_count) = counting_waker();
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    let other = sender.clone();
    sent(&sender, 1);
    let mut first_fut = sender.send(2);
    let mut second_fut = other.send(3);
    assert!(poll_with(&mut first_fut, &first.sync).is_pending());
    assert!(poll_with(&mut second_fut, &second.sync).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(first_count.load(Ordering::SeqCst), 1);
    assert_eq!(second_count.load(Ordering::SeqCst), 1);
    // One slot: one send lands, the other waits again and the next pop wakes it.
    assert!(poll_with(&mut first_fut, &first.sync).is_ready());
    assert!(poll_with(&mut second_fut, &second.sync).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(2));
    assert_eq!(second_count.load(Ordering::SeqCst), 2);
    assert!(poll_with(&mut second_fut, &second.sync).is_ready());
    assert_eq!(receiver.pop().unwrap(), Some(3));
}

#[test]
fn a_pop_wakes_only_while_a_send_waits() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = bounded(noop_local_waker(), 2);
    sent(&sender, 1);
    sent(&sender, 2);
    let mut fut = sender.send(3);
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(receiver.pop().unwrap(), Some(2));
    assert_eq!(receiver.pop().unwrap(), None);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn the_send_wake_runs_after_the_borrow() {
    let slot = Rc::new(Cell::new(None));
    let (local, popped) = popping(&slot);
    let (sync, _) = counting_waker();
    let cx_waker = sync.sync.clone();
    let (sender, receiver) = homed(
        wake::Waker {
            sync: sync.sync,
            local,
        },
        1,
    );
    let receiver = Rc::new(receiver);
    slot.set(Some(receiver.clone()));
    sent(&sender, 1);
    let mut fut = sender.send(2);
    assert!(poll_with(&mut fut, &cx_waker).is_pending());
    // The pop wakes the waiting send, which pops again: only fine with the borrow released.
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(popped.get(), 1);
    assert!(poll_with(&mut fut, &cx_waker).is_ready());
}

// ---- waking Output ----

#[test]
fn a_send_wakes_output_only_after_an_empty_pop() {
    let (output, count) = counting_local_waker();
    let (sender, receiver) = unbounded(output);
    sent(&sender, 1);
    sent(&sender, 2);
    assert_eq!(count.get(), 1);
    assert_eq!(receiver.pop().unwrap(), Some(1));
    sent(&sender, 3);
    assert_eq!(count.get(), 1);
    assert_eq!(receiver.pop().unwrap(), Some(2));
    assert_eq!(receiver.pop().unwrap(), Some(3));
    assert_eq!(receiver.pop().unwrap(), None);
    sent(&sender, 4);
    assert_eq!(count.get(), 2);
}

#[test]
fn a_waiting_send_does_not_wake_output() {
    let (output, count) = counting_local_waker();
    let (sender, _receiver) = bounded(output, 1);
    sent(&sender, 1);
    assert_eq!(count.get(), 1);
    let mut fut = sender.send(2);
    assert!(poll_with(&mut fut, Waker::noop()).is_pending());
    assert_eq!(count.get(), 1);
}

#[test]
fn the_output_wake_runs_after_the_borrow() {
    let slot = Rc::new(Cell::new(None));
    let (output, popped) = popping(&slot);
    let (sender, receiver) = unbounded(output);
    slot.set(Some(Rc::new(receiver)));
    sent(&sender, 1);
    assert_eq!(popped.get(), 1);
}

// ---- try_send ----

#[test]
fn try_send_refuses_exactly_at_the_bound() {
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    assert_eq!(sender.try_send(1).unwrap(), Accept::Accepted);
    assert_eq!(sender.try_send(2).unwrap(), Accept::Full(2));
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(sender.try_send(2).unwrap(), Accept::Accepted);
}

#[test]
fn try_send_wakes_output_like_send() {
    let (output, count) = counting_local_waker();
    let (sender, receiver) = unbounded(output);
    assert_eq!(sender.try_send(1).unwrap(), Accept::Accepted);
    assert_eq!(sender.try_send(2).unwrap(), Accept::Accepted);
    assert_eq!(count.get(), 1);
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(receiver.pop().unwrap(), Some(2));
    assert_eq!(receiver.pop().unwrap(), None);
    assert_eq!(sender.try_send(3).unwrap(), Accept::Accepted);
    assert_eq!(count.get(), 2);
}

// ---- send_with_timeout ----

#[test]
fn a_timed_send_queues_once_a_pop_frees_room() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    sent(&sender, 1);
    let mut fut = sender.send_with_timeout(2, Duration::from_secs(60));
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll_with(&mut fut, &foreign.sync),
        Poll::Ready(Ok(None))
    ));
    assert_eq!(receiver.pop().unwrap(), Some(2));
}

#[test]
fn an_elapsed_timed_send_hands_the_item_back() {
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    sent(&sender, 1);
    // Zero: the deadline has passed by the first poll (`Instant` is monotonic).
    let mut fut = sender.send_with_timeout(2, Duration::ZERO);
    assert!(matches!(
        poll_with(&mut fut, Waker::noop()),
        Poll::Ready(Ok(Some(2)))
    ));
    assert_eq!(receiver.pop().unwrap(), Some(1));
    assert_eq!(receiver.pop().unwrap(), None);
}

#[test]
fn room_beats_an_elapsed_timeout() {
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    let mut fut = sender.send_with_timeout(1, Duration::ZERO);
    assert!(matches!(
        poll_with(&mut fut, Waker::noop()),
        Poll::Ready(Ok(None))
    ));
    assert_eq!(receiver.pop().unwrap(), Some(1));
}

#[test]
fn a_timed_send_duration_max_saturates() {
    let (sender, _receiver) = bounded(noop_local_waker(), 1);
    sent(&sender, 1);
    let mut fut = sender.send_with_timeout(2, Duration::MAX);
    assert!(poll_with(&mut fut, Waker::noop()).is_pending());
}

#[test]
fn a_timed_send_counts_from_the_call_and_cancels_on_drop() {
    let home = home(noop_waker());
    let timers = home.timers.clone();
    let (sender, _receiver) = channel(noop_local_waker(), home, NonZeroUsize::new(1));
    sent(&sender, 1);
    let wait = Duration::from_secs(60);
    let before = Instant::now();
    let mut fut = sender.send_with_timeout(2, wait);
    let called = Instant::now();
    assert!(poll_with(&mut fut, Waker::noop()).is_pending());
    assert!((before + wait..=called + wait).contains(&timers.earliest().unwrap()));
    drop(fut);
    assert_eq!(timers.earliest(), None);
}
