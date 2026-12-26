//! Every edge type drains its buffer before reporting Closed.

use super::mock::Signal;
use crate::Message;
use crate::edge::sync::tests::{READS, join_within};
use crate::error::Error;
use crate::graph::{Closeable, Receivable, TryPush, TryPushable};
use crate::node::routine::Accept;
use crate::poll::context::mock::noop_context;
use crate::poll::edge;
use crate::poll::future::{self, Input};
use crate::poll::input;
use crate::sync::Receiver;
use crate::wake::mock;
use core::pin::Pin;
use std::thread;

fn assert_closed<T: core::fmt::Debug>(result: Result<T, Error>) {
    match result {
        Err(e) if e.is_closed() => {}
        other => panic!("expected Closed, got {:?}", other),
    }
}

#[test]
fn sync_edge_read_front() -> Result<(), Error> {
    let rx = Receiver::<Message<usize>>::new();
    let mut tx = rx.sender();
    tx.push_back(Message::Data(1))?;
    tx.push_back(Message::Flush("f".into()))?;
    tx.close()?;

    assert_closed(tx.push_back(Message::Data(2)));
    assert_eq!(rx.read_front()?, Message::Data(1));
    assert_eq!(rx.read_front()?, Message::Flush("f".into()));
    assert_closed(rx.read_front());
    Ok(())
}

#[test]
fn sync_edge_poll() -> Result<(), Error> {
    let rx = Receiver::<Message<usize>>::new();
    let mut tx = rx.sender();
    tx.push_back(Message::Flush("f".into()))?;
    tx.close()?;

    assert_eq!(rx.poll()?, Some(Message::Flush("f".into())));
    assert_closed(rx.poll());
    Ok(())
}

#[test]
fn sync_edge_read_all() -> Result<(), Error> {
    let rx = Receiver::<Message<usize>>::new();
    let mut tx = rx.sender();
    tx.push_back(Message::Data(1))?;
    tx.push_back(Message::Flush("f".into()))?;
    tx.close()?;

    assert_eq!(
        rx.read_all()?,
        vec![Message::Data(1), Message::Flush("f".into())]
    );
    assert_closed(rx.read_all());
    Ok(())
}

/// Every read ends once nothing can arrive, both when nobody ever connected and when the receiver
/// has closed under a sender that still lives. Only `poll` waits for a first sender.
#[test]
fn sync_edge_reads_end_when_nothing_can_arrive() {
    for read in READS {
        let rx = Receiver::<Message<usize>>::new();
        assert_eq!(rx.poll().unwrap(), None);
        // On its own thread, so that a read which waits fails instead of hanging.
        let (rx, unconnected) = join_within(thread::spawn(move || {
            let result = read(&rx);
            (rx, result)
        }));
        assert_closed(unconnected);

        let tx = rx.sender();
        tx.push_back(Message::Data(1)).unwrap();
        rx.close().unwrap();
        assert_eq!(rx.poll().unwrap(), Some(Message::Data(1)));
        assert_closed(join_within(thread::spawn(move || read(&rx))));
    }
}

/// The last sender is gone, but every read still gets what it left behind before `Closed`.
#[test]
fn sync_edge_close_by_drop() {
    for read in READS {
        let rx = Receiver::<Message<usize>>::new();
        let tx = rx.sender();
        tx.push_back(Message::Flush("f".into())).unwrap();
        drop(tx);

        assert_eq!(read(&rx).unwrap(), vec![Message::Flush("f".into())]);
        assert_closed(join_within(thread::spawn(move || read(&rx))));
    }
}

#[test]
fn poll_input_edge() -> Result<(), Error> {
    let rx = input::sync::Receiver::<Message<usize>>::new(core::task::Waker::noop().clone(), None);
    let mut tx = rx.sender();
    tx.push_back(Message::Data(1))?;
    tx.push_back(Message::Flush("f".into()))?;
    tx.close()?;

    assert_closed(tx.push_back(Message::Data(2)));
    assert_eq!(rx.poll()?, Some(Message::Data(1)));
    assert_eq!(rx.poll()?, Some(Message::Flush("f".into())));
    assert_closed(rx.poll());
    Ok(())
}

#[test]
fn poll_local_edge() -> Result<(), Error> {
    let (mut tx, mut rx) = edge::channel::<Message<usize, Signal>>(mock::noop_local_waker(), None);
    assert_eq!(tx.try_push(Message::Data(1))?, TryPush::Pushed);
    assert_eq!(tx.try_push(Message::Flush("f".into()))?, TryPush::Pushed);
    tx.close()?;

    assert_closed(tx.try_push(Message::Data(2)).map(|_| ()));
    assert_eq!(rx.try_recv()?, Some(Message::Data(1)));
    assert_eq!(rx.try_recv()?, Some(Message::Flush("f".into())));
    assert_closed(rx.try_recv());
    Ok(())
}

/// The future input queue closes itself on Flush; renew opens the next segment's.
#[test]
fn future_input_queue() -> Result<(), Error> {
    let (mut sender, receiver) =
        future::input::channel(mock::noop_local_waker(), noop_context(), None);
    let waker = core::task::Waker::noop();
    let mut cx = core::task::Context::from_waker(waker);
    assert_eq!(sender.try_send(1)?, Accept::Accepted);
    sender.flush()?;

    let mut recv = receiver.recv();
    assert!(matches!(
        Pin::new(&mut recv).poll(&mut cx),
        core::task::Poll::Ready(Ok(Input::Data(1)))
    ));
    let mut recv = receiver.recv();
    assert!(matches!(
        Pin::new(&mut recv).poll(&mut cx),
        core::task::Poll::Ready(Ok(Input::Flush))
    ));
    let mut recv = receiver.recv();
    match Pin::new(&mut recv).poll(&mut cx) {
        core::task::Poll::Ready(result) => assert_closed(result.map(|_| ())),
        core::task::Poll::Pending => panic!("expected Closed after Flush"),
    }
    sender.renew().map(|_| ())
}
