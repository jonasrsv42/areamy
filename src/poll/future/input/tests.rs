use super::{Input, Receiver, Sender, channel};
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

fn unbounded() -> (Sender<usize>, Receiver<usize>) {
    homed(noop_waker())
}

fn homed(wake: wake::Waker) -> (Sender<usize>, Receiver<usize>) {
    channel(noop_local_waker(), home(wake), None)
}

fn bounded(input: LocalWaker, bound: usize) -> (Sender<usize>, Receiver<usize>) {
    channel(input, home(noop_waker()), NonZeroUsize::new(bound))
}

fn poll_once<F: Future + Unpin>(fut: &mut F) -> Poll<F::Output> {
    poll_with(fut, Waker::noop())
}

fn poll_with<F: Future + Unpin>(fut: &mut F, waker: &Waker) -> Poll<F::Output> {
    let mut cx = Context::from_waker(waker);
    Pin::new(fut).poll(&mut cx)
}

fn accepted(sender: &Sender<usize>, item: usize) {
    assert_eq!(sender.try_send(item).unwrap(), Accept::Accepted);
}

// ---- bound and refusal ----

#[test]
fn try_send_refuses_exactly_at_the_bound() {
    let (sender, _receiver) = bounded(noop_local_waker(), 2);
    accepted(&sender, 1);
    accepted(&sender, 2);
    assert_eq!(sender.try_send(3).unwrap(), Accept::Full(3));
}

#[test]
fn unbounded_never_refuses() {
    let (sender, _receiver) = unbounded();
    for item in 0..1000 {
        accepted(&sender, item);
    }
}

#[test]
fn the_first_pop_after_a_refusal_wakes_input_once() {
    let (input, count) = counting_local_waker();
    let (sender, receiver) = bounded(input, 2);
    accepted(&sender, 1);
    accepted(&sender, 2);
    assert_eq!(sender.try_send(3).unwrap(), Accept::Full(3));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(_))
    ));
    assert_eq!(count.get(), 1);
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(_))
    ));
    assert_eq!(count.get(), 1);
}

#[test]
fn a_pop_without_a_refusal_wakes_nobody() {
    let (input, count) = counting_local_waker();
    let (sender, receiver) = bounded(input, 2);
    accepted(&sender, 1);
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(_))
    ));
    assert_eq!(count.get(), 0);
}

#[test]
fn every_refusal_owes_a_wake() {
    let (input, count) = counting_local_waker();
    let (sender, receiver) = bounded(input, 1);
    for expected in 1..=2 {
        accepted(&sender, expected);
        assert_eq!(sender.try_send(0).unwrap(), Accept::Full(0));
        assert!(matches!(
            poll_once(&mut receiver.recv()),
            Poll::Ready(Ok(_))
        ));
        assert_eq!(count.get(), expected);
    }
}

#[test]
fn popping_a_flush_after_a_refusal_wakes_input() {
    let (input, count) = counting_local_waker();
    let (sender, receiver) = bounded(input, 1);
    sender.flush().unwrap();
    assert_eq!(sender.try_send(1).unwrap(), Accept::Full(1));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Flush))
    ));
    assert_eq!(count.get(), 1);
}

#[test]
fn flush_lands_past_the_bound() {
    let (sender, receiver) = bounded(noop_local_waker(), 1);
    accepted(&sender, 1);
    sender.flush().unwrap();
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Data(1)))
    ));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Flush))
    ));
}

#[test]
fn the_input_wake_runs_after_the_borrow() {
    // Input's wake re-enters the queue, as a same-thread wake may.
    let slot: Rc<Cell<Option<Sender<usize>>>> = Rc::new(Cell::new(None));
    let reentered = Rc::new(Cell::new(false));
    let input = {
        let (slot, reentered) = (slot.clone(), reentered.clone());
        local_waker(move || {
            if let Some(sender) = slot.take() {
                reentered.set(sender.try_send(9).is_ok());
                slot.set(Some(sender));
            }
        })
    };
    let (sender, receiver) = bounded(input, 1);
    accepted(&sender, 1);
    assert_eq!(sender.try_send(2).unwrap(), Accept::Full(2));
    slot.set(Some(sender));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(_))
    ));
    assert!(reentered.get());
}

// ---- waking the future ----

#[test]
fn a_send_wakes_a_parked_home_recv_locally() {
    let (sync, sync_count) = counting_waker();
    let (local, local_count) = counting_local_waker();
    let cx_waker = sync.sync.clone();
    let (sender, receiver) = homed(wake::Waker {
        sync: sync.sync,
        local,
    });
    let mut fut = receiver.recv();
    assert!(poll_with(&mut fut, &cx_waker).is_pending());
    accepted(&sender, 1);
    assert_eq!(local_count.get(), 1);
    assert_eq!(sync_count.load(Ordering::SeqCst), 0);
}

#[test]
fn a_send_wakes_a_parked_foreign_waker() {
    let (home, home_count) = counting_waker();
    let (foreign, foreign_count) = counting_waker();
    let (sender, receiver) = homed(home);
    let mut fut = receiver.recv();
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    accepted(&sender, 1);
    assert_eq!(foreign_count.load(Ordering::SeqCst), 1);
    assert_eq!(home_count.load(Ordering::SeqCst), 0);
}

#[test]
fn a_send_wakes_only_while_a_recv_is_parked() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = unbounded();
    accepted(&sender, 1);
    assert!(poll_with(&mut receiver.recv(), &foreign.sync).is_ready());
    accepted(&sender, 2);
    assert_eq!(count.load(Ordering::SeqCst), 0);
    assert!(poll_with(&mut receiver.recv(), &foreign.sync).is_ready());
    let mut fut = receiver.recv();
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    accepted(&sender, 3);
    accepted(&sender, 4);
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

/// The future's wake runs outside the queue's borrow: it can read the queue at once.
#[test]
fn the_recv_wake_runs_after_the_borrow() {
    let sends: [fn(&Sender<usize>); 2] = [
        |sender| accepted(sender, 1),
        |sender| sender.flush().unwrap(),
    ];
    for send in sends {
        let slot: Rc<Cell<Option<Receiver<usize>>>> = Rc::default();
        let read = Rc::new(Cell::new(false));
        let local = {
            let (slot, read) = (slot.clone(), read.clone());
            local_waker(move || {
                if let Some(receiver) = slot.take() {
                    read.set(matches!(
                        poll_once(&mut receiver.recv()),
                        Poll::Ready(Ok(_))
                    ));
                }
            })
        };
        let sync = counting_waker().0.sync;
        let (sender, receiver) = homed(wake::Waker {
            sync: sync.clone(),
            local,
        });
        assert!(poll_with(&mut receiver.recv(), &sync).is_pending());
        slot.set(Some(receiver));
        send(&sender);
        assert!(read.get());
    }
}

#[test]
fn a_flush_wakes_a_parked_recv() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = unbounded();
    let mut fut = receiver.recv();
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    sender.flush().unwrap();
    assert_eq!(count.load(Ordering::SeqCst), 1);
}

#[test]
fn a_parked_timed_recv_is_woken_by_a_send() {
    let (foreign, count) = counting_waker();
    let (sender, receiver) = unbounded();
    let mut fut = receiver.recv_with_timeout(Duration::from_secs(60));
    assert!(poll_with(&mut fut, &foreign.sync).is_pending());
    accepted(&sender, 1);
    assert_eq!(count.load(Ordering::SeqCst), 1);
    assert!(matches!(
        poll_once(&mut fut),
        Poll::Ready(Ok(Some(Input::Data(1))))
    ));
}

// ---- renew ----

#[test]
fn renew_opens_a_fresh_queue_with_the_same_wakes_bound_and_timers() {
    let (input, input_count) = counting_local_waker();
    let (home, home_count) = counting_local_waker();
    let (sync, _) = counting_waker();
    let cx_waker = sync.sync.clone();
    let wake = wake::Waker {
        sync: sync.sync,
        local: home,
    };
    let home = self::home(wake);
    let timers = home.timers.clone();
    let (mut sender, receiver) = channel(input, home, NonZeroUsize::new(1));
    sender.flush().unwrap();
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Flush))
    ));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Err(_))
    ));

    let receiver = sender.renew().unwrap();
    // Home carried over: a parked recv is woken locally.
    let mut fut = receiver.recv();
    assert!(poll_with(&mut fut, &cx_waker).is_pending());
    accepted(&sender, 1);
    assert_eq!(home_count.get(), 1);
    // Bound and Input waker carried over.
    assert_eq!(sender.try_send(2).unwrap(), Accept::Full(2));
    assert!(matches!(
        poll_with(&mut fut, &cx_waker),
        Poll::Ready(Ok(Input::Data(1)))
    ));
    assert_eq!(input_count.get(), 1);
    // Timers carried over: a timed recv is armed where the poll thread looks.
    let mut fut = receiver.recv_with_timeout(Duration::from_secs(60));
    assert!(poll_once(&mut fut).is_pending());
    assert!(timers.earliest().is_some());
}

const UNREAD: &str = "without reading all of its input";

fn renew_fails_with(sender: &mut Sender<usize>, message: &str) {
    match sender.renew() {
        Err(e) => assert!(e.to_string().contains(message), "{e}"),
        Ok(_) => panic!("renewed, expected {message:?}"),
    }
}

#[test]
fn renew_rejects_an_unread_flush() {
    // Every input's Flush must be read, even when the routine stops at another's.
    let (mut sender, _receiver) = unbounded();
    sender.flush().unwrap();
    renew_fails_with(&mut sender, UNREAD);
}

#[test]
fn renew_rejects_unread_data_before_a_flush() {
    let (mut sender, _receiver) = unbounded();
    accepted(&sender, 1);
    sender.flush().unwrap();
    renew_fails_with(&mut sender, UNREAD);
}

#[test]
fn renew_rejects_an_open_queue() {
    let (mut sender, _receiver) = unbounded();
    renew_fails_with(&mut sender, "before its input ended with a Flush");
}

#[test]
fn renew_rejects_an_undrained_queue() {
    let (mut sender, receiver) = unbounded();
    sender.flush().unwrap();
    assert!(poll_once(&mut receiver.recv()).is_ready());
    accepted(&sender, 1);
    renew_fails_with(&mut sender, UNREAD);
}

#[test]
fn renew_reuses_the_block_once_the_receiver_is_gone() {
    let (mut sender, receiver) = bounded(noop_local_waker(), 1);
    let before = Rc::as_ptr(&sender.shared);
    sender.flush().unwrap();
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Flush))
    ));
    drop(receiver);
    let receiver = sender.renew().unwrap();
    assert_eq!(Rc::as_ptr(&sender.shared), before);
    // Open again, bound kept.
    accepted(&sender, 7);
    assert_eq!(sender.try_send(8).unwrap(), Accept::Full(8));
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Ok(Input::Data(7)))
    ));
}

#[test]
fn renew_allocates_when_a_receiver_is_kept() {
    let (mut sender, receiver) = unbounded();
    let before = Rc::as_ptr(&sender.shared);
    sender.flush().unwrap();
    assert!(poll_once(&mut receiver.recv()).is_ready());
    let _fresh = sender.renew().unwrap();
    assert_ne!(Rc::as_ptr(&sender.shared), before);
    // The kept receiver stays on the old, closed queue.
    assert!(matches!(
        poll_once(&mut receiver.recv()),
        Poll::Ready(Err(e)) if e.is_closed()
    ));
}

// ---- recv_with_timeout: data / flush / closed paths ----

#[test]
fn timeout_duration_max_saturates() {
    // Duration::MAX as "never" must not panic on Instant overflow.
    let (_sender, receiver) = unbounded();
    let mut fut = receiver.recv_with_timeout(Duration::MAX);
    assert!(matches!(poll_once(&mut fut), Poll::Pending));
}

#[test]
fn a_timed_recv_counts_from_the_call_and_cancels_on_drop() {
    let home = home(noop_waker());
    let timers = home.timers.clone();
    let (_sender, receiver) = channel::<usize>(noop_local_waker(), home, None);
    let wait = Duration::from_secs(60);
    let before = Instant::now();
    let mut fut = receiver.recv_with_timeout(wait);
    let called = Instant::now();
    assert!(poll_once(&mut fut).is_pending());
    assert!((before + wait..=called + wait).contains(&timers.earliest().unwrap()));
    drop(fut);
    assert_eq!(timers.earliest(), None);
}

#[test]
fn timeout_returns_flush_and_marks_closed() {
    let (sender, receiver) = unbounded();
    sender.flush().unwrap();
    let mut fut = receiver.recv_with_timeout(Duration::from_secs(60));
    assert!(matches!(
        poll_once(&mut fut),
        Poll::Ready(Ok(Some(Input::Flush)))
    ));
    // After Flush, subsequent recvs see the queue closed.
    let mut next = receiver.recv_with_timeout(Duration::from_secs(60));
    assert!(matches!(poll_once(&mut next), Poll::Ready(Err(_))));
}

#[test]
fn an_elapsed_timeout_returns_none() {
    // Zero: the deadline has passed by the first poll (`Instant` is monotonic).
    let (_sender, receiver) = unbounded();
    let mut fut = receiver.recv_with_timeout(Duration::ZERO);
    assert!(matches!(poll_once(&mut fut), Poll::Ready(Ok(None))));
}

#[test]
fn a_buffered_item_beats_an_elapsed_timeout() {
    let (sender, receiver) = unbounded();
    accepted(&sender, 99);
    let mut fut = receiver.recv_with_timeout(Duration::ZERO);
    let Poll::Ready(Ok(Some(Input::Data(n)))) = poll_once(&mut fut) else {
        panic!("expected Ready(Some(Data)) — item beats timeout");
    };
    assert_eq!(n, 99);
}
