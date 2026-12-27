use super::*;
use crate::poll::Context;
use crate::tests::support::live_bytes;
use crate::thread::Threaded;

use alloc::rc::Rc;
use core::cell::Cell;
use core::task::Poll;
use std::time::Instant;

crate::thread_id!(GraphThread);

struct Idle;

impl Threaded for Idle {
    type ThreadId = GraphThread;
}

impl Pollable for Idle {
    fn poll(&mut self, _cx: &mut Context) -> Result<Poll<()>, Error> {
        Ok(Poll::Pending)
    }
}

fn fails_with(graph: Graph<'static, GraphThread>, message: &str) {
    match graph.finish() {
        Err(e) => assert!(e.to_string().contains(message), "{e}"),
        Ok(_) => panic!("finished, expected {message:?}"),
    }
}

#[test]
fn the_runtime_polls_with_the_wakers_handed_out() {
    let mut reservations = Reservations::<GraphThread>::new();
    let reserved = reservations.reserve();
    let early = reserved.waker().clone();
    let mut graph = reservations.local();
    let slot = graph.claim(reserved);
    let late = graph.slot();
    let late_cx = late.cx().clone();
    graph.add(slot, Idle);
    graph.add(late, Idle);
    let (runtime, mut consumer) = graph.finish().unwrap();
    let cx = |id: NodeId| &runtime.nodes[id].as_ref().expect("added").cx;
    assert!(early.will_wake(&cx(0).wake.sync));
    assert!(late_cx.wake.sync.will_wake(&cx(1).wake.sync));
    assert!(late_cx.wake.local.will_wake(&cx(1).wake.local));
    assert_eq!(consumer.woken(), [0, 1]);
    early.wake();
    assert_eq!(consumer.woken(), [0]);
    late_cx.wake.local.wake();
    assert_eq!(consumer.woken(), [1]);
    late_cx.wake.sync.wake();
    assert_eq!(consumer.woken(), [1]);
    cx(0).wake_at(Instant::now());
    assert!(consumer.timers().earliest().is_some());
}

/// As the poll thread runs it: every node polls once first, in id order, whatever order they
/// were added in.
#[test]
fn finish_marks_every_node_for_a_first_poll_in_id_order() {
    let mut reservations = Reservations::<GraphThread>::new();
    let reserved = reservations.reserve();
    let mut graph = reservations.local();
    let late = graph.slot();
    graph.add(late, Idle);
    let slot = graph.claim(reserved);
    graph.add(slot, Idle);
    let (runtime, mut consumer) = graph.finish().unwrap();
    assert_eq!(runtime.nodes.len(), 2);
    assert_eq!(consumer.woken(), [0, 1]);
}

#[test]
fn a_node_reserved_but_never_added_fails_the_build() {
    let mut reservations = Reservations::<GraphThread>::new();
    let _orphan = reservations.reserve();
    let mut graph = reservations.local();
    let slot = graph.slot();
    graph.add(slot, Idle);
    fails_with(graph, "slot 0 is empty");
}

#[test]
fn a_slot_made_but_never_added_fails_the_build() {
    let mut graph = Reservations::<GraphThread>::new().local();
    let slot = graph.slot();
    graph.add(slot, Idle);
    let _orphan = graph.slot();
    fails_with(graph, "slot 1 is empty");
}

/// Another thread's slot past this graph's ids: its pollable drops, and the graph builds without it.
#[test]
fn a_slot_past_the_graph_is_dropped() {
    struct Dropped(Rc<Cell<bool>>);
    impl Threaded for Dropped {
        type ThreadId = GraphThread;
    }

    impl Pollable for Dropped {
        fn poll(&mut self, _cx: &mut Context) -> Result<Poll<()>, Error> {
            Ok(Poll::Pending)
        }
    }
    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.set(true);
        }
    }
    let mut other = Reservations::<GraphThread>::new().local();
    let _first = other.slot();
    let past = other.slot();
    let mut graph = Reservations::<GraphThread>::new().local();
    let slot = graph.slot();
    graph.add(slot, Idle);
    let dropped = Rc::new(Cell::new(false));
    graph.add(past, Dropped(dropped.clone()));
    assert!(dropped.get());
    let (runtime, _) = graph.finish().unwrap();
    assert_eq!(runtime.nodes.len(), 1);
}

/// A graph's build, finished and dropped, frees all it made.
#[test]
fn a_graph_frees_all_it_made() {
    let life = || {
        let mut reservations = Reservations::<GraphThread>::new();
        let reserved = reservations.reserve();
        let mut graph = reservations.local();
        let slot = graph.claim(reserved);
        graph.add(slot, Idle);
        let slot = graph.slot();
        graph.add(slot, Idle);
        drop(graph.finish().unwrap());
    };
    life();
    let before = live_bytes();
    life();
    assert_eq!(live_bytes(), before);
}
