use super::*;
use crate::tests::support::{DEADLINE, deadline};
use alloc::sync::Arc;
use alloc::vec::Vec;
use core::sync::atomic::AtomicBool;
use core::time::Duration;
use core::{hint, iter, mem};
use std::sync::Barrier;
use std::thread;
use std::time::Instant;

fn started(n: usize) -> TreiberStack {
    let stack = TreiberStack::new();
    stack.init(n);
    stack
}

/// The rest of the batch at `walk`, each id released. Capped one past the nodes, so a cycle fails
/// the test instead of hanging it.
fn rest(stack: &TreiberStack, walk: &mut Link) -> Vec<NodeId> {
    let cap = stack.nodes.get().map_or(0, Nodes::len) + 1;
    iter::from_fn(|| stack.next(walk)).take(cap).collect()
}

fn batch(stack: &TreiberStack) -> Vec<NodeId> {
    let mut walk = stack.take();
    rest(stack, &mut walk)
}

/// Seeded xorshift.
struct Rng(u64);

impl Rng {
    fn below(&mut self, bound: usize) -> usize {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        (self.0 % bound as u64) as usize
    }
}

// ---- batches ----

#[test]
fn a_batch_is_every_push_once_newest_first() {
    let stack = started(8);
    stack.push(5);
    stack.push(3);
    stack.push(5);
    stack.push(7);
    assert_eq!(batch(&stack), [7, 3, 5]);
    assert!(batch(&stack).is_empty());
    stack.push(5);
    assert_eq!(batch(&stack), [5]);
}

/// The claim/release handshake, step by step.
#[test]
fn a_push_coalesces_until_the_release_and_claims_after_it() {
    let stack = started(4);
    stack.push(1);
    stack.push(2);
    // Queued in the stack.
    stack.push(1);
    let mut walk = stack.take();
    // Taken, not yet released.
    stack.push(1);
    assert_eq!(stack.take(), Link::NONE);
    assert_eq!(stack.next(&mut walk), Some(2));
    assert_eq!(stack.next(&mut walk), Some(1));
    // Released: a wake during its poll pushes it anew.
    stack.push(1);
    assert_eq!(stack.next(&mut walk), None);
    assert_eq!(batch(&stack), [1]);
}

/// The walk goes on from the link read before the release.
#[test]
fn a_node_pushed_again_mid_batch_keeps_the_batch_whole() {
    let stack = started(4);
    for id in 0..4 {
        stack.push(id);
    }
    let mut walk = stack.take();
    assert_eq!(stack.next(&mut walk), Some(3));
    stack.push(3);
    stack.push(0);
    assert_eq!(rest(&stack, &mut walk), [2, 1, 0]);
    assert_eq!(batch(&stack), [3]);
}

/// Random pushes, takes and walk steps against a model: the queued ids, the stack oldest first,
/// and the batch being walked.
#[test]
fn pushes_and_walks_match_a_model() {
    let n = 200;
    let stack = started(n);
    let mut queued = vec![false; n];
    let mut pushed: Vec<NodeId> = Vec::new();
    // Popped from the back: newest first.
    let mut walking: Vec<NodeId> = Vec::new();
    let mut walk = Link::NONE;
    let mut rng = Rng(5);
    for step in 0..40_000 {
        if rng.below(3) == 0 {
            // Mostly low ids, so pushes often meet queued ones.
            let span = 1 + rng.below(n);
            let id = rng.below(span);
            stack.push(id);
            if !queued[id] {
                queued[id] = true;
                pushed.push(id);
            }
        } else if walking.is_empty() {
            walk = stack.take();
            let top = pushed.last().map_or(Link::NONE, |&id| Link::of(id));
            assert_eq!(walk, top, "step {step}");
            walking = mem::take(&mut pushed);
        } else {
            let id = walking.pop();
            assert_eq!(stack.next(&mut walk), id, "step {step}");
            if let Some(id) = id {
                queued[id] = false;
            }
        }
    }
}

/// A link to an id without a node is a stack bug: debug builds catch it.
#[cfg(debug_assertions)]
#[test]
#[should_panic(expected = "batch links id 9, past the graph")]
fn a_link_past_the_graph_fails_debug_builds() {
    let stack = started(4);
    stack.next(&mut Link::of(9));
}

// ---- the claim/release race ----

/// The producer writes a node's data and pushes it while the consumer releases the node and reads
/// the data. If the consumer reads old data and the push finds the node queued, the wake is lost
/// and nobody reads the last value. The pause after each pass grows with the round, so that the
/// pushes land at different points of the release.
///
/// Only a stress test: it can pass on a broken stack.
#[test]
fn a_push_racing_the_release_never_loses_its_wake() {
    let _deadline = deadline(DEADLINE);
    const IDS: usize = 4;
    const ROUNDS: usize = 1 << 18;
    let cells = || [const { AtomicUsize::new(0) }; IDS];
    let (stack, data, seen) = (started(IDS), cells(), cells());
    let stop = AtomicBool::new(false);
    // Asserted after the scope: a panic in it would wait for a consumer that never stops.
    let lost = thread::scope(|s| {
        s.spawn(|| {
            while !stop.load(Ordering::Relaxed) {
                let mut walk = stack.take();
                while let Some(id) = stack.next(&mut walk) {
                    seen[id].store(data[id].load(Ordering::Relaxed), Ordering::Relaxed);
                    // A broken stack can link a cycle.
                    if stop.load(Ordering::Relaxed) {
                        break;
                    }
                }
            }
        });
        let started = Instant::now();
        let lost = (1..=ROUNDS)
            .take_while(|_| started.elapsed() < Duration::from_millis(500))
            .find(|round| {
                for value in [2 * round, 2 * round + 1] {
                    for (id, data) in data.iter().enumerate() {
                        data.store(value, Ordering::Relaxed);
                        stack.push(id);
                    }
                    for _ in 0..round % 64 {
                        hint::spin_loop();
                    }
                }
                let last = 2 * round + 1;
                let pushed = Instant::now();
                while seen.iter().any(|seen| seen.load(Ordering::Relaxed) != last) {
                    if pushed.elapsed() > Duration::from_secs(2) {
                        return true;
                    }
                    hint::spin_loop();
                }
                false
            });
        stop.store(true, Ordering::Relaxed);
        lost
    });
    assert_eq!(lost, None, "the round that lost a wake");
}

// ---- init ----

/// `n` is the first id past the graph.
#[test]
fn a_push_past_the_graph_is_dropped() {
    let stack = started(4);
    stack.push(4);
    assert!(batch(&stack).is_empty());
}

#[test]
fn a_push_before_init_pushes_nothing() {
    let stack = TreiberStack::new();
    stack.push(1);
    assert!(batch(&stack).is_empty());
    stack.init(4);
    assert!(batch(&stack).is_empty());
    stack.push(1);
    assert_eq!(batch(&stack), [1]);
}

/// Init lands between the push's look for the nodes and its RMW.
#[test]
fn a_push_that_missed_the_nodes_finds_them_after_its_rmw() {
    let stack = TreiberStack::new();
    stack.init(4);
    stack.push_early(2);
    assert_eq!(batch(&stack), [2]);
}

/// Wakers push from before init until after it, init coming later each round: the push each
/// makes once it has seen init lands, and nothing else is pushed.
#[test]
fn pushes_racing_init_all_land_once_init_is_seen() {
    let _deadline = deadline(DEADLINE);
    let n = 133;
    let pushed = [0, 1, 63, 65, n - 1];
    for round in 0..20 {
        let stack = Arc::new(TreiberStack::new());
        let seen = Arc::new(AtomicBool::new(false));
        let go = Arc::new(Barrier::new(pushed.len() + 1));
        let wakers: Vec<_> = pushed
            .iter()
            .map(|&id| {
                let (stack, seen, go) = (stack.clone(), seen.clone(), go.clone());
                thread::spawn(move || {
                    go.wait();
                    loop {
                        stack.push(id);
                        if seen.load(Ordering::SeqCst) {
                            stack.push(id);
                            break;
                        }
                        // More wakers than cores would starve init.
                        thread::yield_now();
                    }
                })
            })
            .collect();
        go.wait();
        // Busy, so the delay doesn't wait on the wakers' turns.
        for _ in 0..round * 200 {
            hint::spin_loop();
        }
        stack.init(n);
        seen.store(true, Ordering::SeqCst);
        for waker in wakers {
            waker.join().unwrap();
        }
        let mut landed = batch(&stack);
        landed.sort_unstable();
        assert_eq!(landed, pushed, "round {round}");
    }
}
