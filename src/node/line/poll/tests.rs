//! Node tests: GraphBuilder::build, Upstream::build, and wiring order.

use super::builder::Options;
use super::node::Line;
use super::types::{LineConstraint, Types};
use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::fatal;
use crate::graph::{Edge, Get, Out, Receivable, TryPushable};
use crate::message::Message;
use crate::node::line::poll::routine::tests::MockLine;
use crate::poll::context::mock::noop_context;
use crate::poll::edge::{self, Async, Deferred, Direct, Null};
use crate::poll::graph::Runtime;
use crate::poll::graph::{Graph, GraphBuilder, Reservations};
use crate::poll::traits::Upstream;
use crate::poll::{Budget, Wakers};
use crate::thread::{ThreadId, Threaded};
use crate::wake::mock::noop_local_waker;
use crate::{Pushable, Pushes, Trackable, Via, work};
use core::cell::RefCell;
use core::num::NonZeroUsize;

crate::thread_id!(TestThread);

fn mock_factory() -> impl FnOnce(Wakers) -> MockLine + Send {
    |wakers| MockLine::new(wakers)
}

/// The runtime `node` builds into, from the nodes `reservations` reserved.
fn built(
    node: impl GraphBuilder<'static, TestThread>,
    reservations: Reservations<TestThread>,
) -> Runtime<'static, TestThread> {
    let mut graph = reservations.local();
    Box::new(node).build(&mut graph).unwrap();
    graph.finish().unwrap().0
}

/// The same for `node` built as a parent, and the edge it feeds.
fn built_as_parent(
    node: impl Upstream<'static, Message = Message<usize>, ThreadId = TestThread>,
    reservations: Reservations<TestThread>,
) -> (Runtime<'static, TestThread>, edge::Receiver<Message<usize>>) {
    let mut graph = reservations.local();
    let (sender, owner) = edge::channel(noop_local_waker(), None);
    Box::new(node).build(sender, &mut graph).unwrap();
    (graph.finish().unwrap().0, owner)
}

/// Polls the built node at `id` once.
fn poll(
    runtime: &mut Runtime<'static, TestThread>,
    id: usize,
) -> Result<core::task::Poll<()>, Error> {
    let node = runtime.nodes[id].as_mut().expect("a node at every id");
    node.pollable.poll(&mut noop_context())
}

/// Minimal Upstream that produces zero nodes of its own.
struct MockParent;

impl Threaded for MockParent {
    type ThreadId = TestThread;
}

impl Edge<Out> for MockParent {
    type Message = Message<usize>;
}

impl Upstream<'static> for MockParent {
    fn build(
        self: Box<Self>,
        _edge: edge::Sender<Message<usize>>,
        _graph: &mut Graph<'static, TestThread>,
    ) -> Result<(), Error> {
        Ok(())
    }
}

/// A parent that fails to build.
struct FailingParent;

impl Threaded for FailingParent {
    type ThreadId = TestThread;
}

impl Edge<Out> for FailingParent {
    type Message = Message<usize>;
}

impl Upstream<'static> for FailingParent {
    fn build(
        self: Box<Self>,
        _edge: edge::Sender<Message<usize>>,
        _graph: &mut Graph<'static, TestThread>,
    ) -> Result<(), Error> {
        Err(fatal!("no parent"))
    }
}

/// Builds `node`, once as the end of the graph and once as a parent itself: both must fail with the
/// error of its [FailingParent].
#[track_caller]
fn fails_to_build<N>(node: impl Fn(&mut Reservations<TestThread>) -> N)
where
    N: GraphBuilder<'static, TestThread>
        + Upstream<'static, Message = Message<usize>, ThreadId = TestThread>,
{
    let mut reservations = Reservations::new();
    let end = Box::new(node(&mut reservations));
    let parent = Box::new(node(&mut reservations));
    let mut graph = reservations.local();
    let (sender, _owner) = edge::channel(noop_local_waker(), None);
    let as_end = GraphBuilder::build(end, &mut graph);
    let as_parent = Upstream::build(parent, sender, &mut graph);
    for built in [as_end, as_parent] {
        let error = built.unwrap_err();
        assert!(error.to_string().contains("no parent"), "{error}");
    }
}

macro_rules! deferred {
    ($reservations:expr) => {
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::deferred(
            mock_factory(),
            $reservations,
        )
    };
}

/// Checked by the compiler, never run: no bound on the data, so none a same-thread node must meet.
/// The node crosses to its thread; its messages don't.
#[expect(dead_code)]
fn same_thread_data_need_not_be_send<'params, T: Types<'params>>() {
    fn builds<'params, ThreadIdType: ThreadId, N: GraphBuilder<'params, ThreadIdType>>() {}
    fn owned<'params, N: Upstream<'params>>() {}
    builds::<T::ThreadId, Line<'params, Async, Deferred, T>>();
    builds::<T::ThreadId, Line<'params, Async, Direct, T>>();
    owned::<Line<'params, Async, Deferred, T>>();
}

/// Builds a node connected in one of the ways that end the graph.
#[track_caller]
fn builds<N: GraphBuilder<'static, TestThread>>(
    node: impl FnOnce(&mut Reservations<TestThread>) -> N,
) {
    let mut reservations = Reservations::new();
    let node = node(&mut reservations);
    assert_eq!(built(node, reservations).nodes.len(), 3);
}

/// The same for a node that another one owns.
#[track_caller]
fn builds_as_parent<N>(node: impl FnOnce(&mut Reservations<TestThread>) -> N)
where
    N: Upstream<'static, Message = Message<usize>, ThreadId = TestThread>,
{
    let mut reservations = Reservations::new();
    let node = node(&mut reservations);
    assert_eq!(built_as_parent(node, reservations).0.nodes.len(), 3);
}

/// Every kind of input with every kind of output, connected in either order.
#[test]
fn a_line_builds_however_it_is_connected() {
    let owned = |line| MockParent.via(line).unwrap();
    builds(|r| deferred!(r).input());
    builds(|r| deferred!(r).input().output());
    builds(|r| deferred!(r).output().input());
    builds(|r| deferred!(r).input().sink(Null::new()));
    builds(|r| deferred!(r).sink(Null::new()).input());

    builds(|r| owned(deferred!(r)));
    builds(|r| owned(deferred!(r)).output());
    builds(|r| MockParent.via(deferred!(r).output()).unwrap());
    builds(|r| owned(deferred!(r)).sink(Null::new()));
    builds(|r| MockParent.via(deferred!(r).sink(Null::new())).unwrap());
    builds(|r| MockParent.via(owned(deferred!(r))).unwrap().output());

    builds_as_parent(|r| deferred!(r).input());
    builds_as_parent(|r| owned(deferred!(r)));
}

#[test]
fn a_parent_that_fails_to_build_fails_the_node() {
    // The first of the parents, or the last.
    fails_to_build(|reservations| {
        let node = FailingParent.via(deferred!(reservations)).unwrap();
        MockParent.via(node).unwrap()
    });
    fails_to_build(|reservations| {
        let node = MockParent.via(deferred!(reservations)).unwrap();
        FailingParent.via(node).unwrap()
    });
}

/// Its owner's edge gets what it outputs, at most its output budget per poll.
#[test]
fn an_owned_node_feeds_its_owner_within_its_budget() {
    let mut reservations = Reservations::new();
    let options = Options {
        bound: None,
        budget: Budget::default().output(NonZeroUsize::MIN),
    };
    let node =
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::with_options(
            mock_factory(),
            &mut reservations,
            options,
        )
        .input();
    let mut upstream: Box<WorkSink> = Get::get(&node).unwrap();
    for value in 0..3 {
        upstream.push(Message::Data(value)).unwrap();
    }
    let (mut runtime, mut owner) = built_as_parent(node, reservations);
    let _ = poll(&mut runtime, 0).unwrap();
    let _ = poll(&mut runtime, 2).unwrap();
    assert_eq!(owner.try_recv().unwrap(), Some(Message::Data(0)));
    assert_eq!(owner.try_recv().unwrap(), None);
}

// Options reach the built phases

type WorkSink = work::DynSink<'static, Message<usize>>;

/// After 3 pushes, one Input poll and one Output poll: what reached downstream.
fn delivered_in_one_round(budget: Budget) -> usize {
    let mut reservations = Reservations::new();
    let options = Options {
        bound: None,
        budget,
    };
    let mut node =
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::with_options(
            mock_factory(),
            &mut reservations,
            options,
        )
        .input()
        .output();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let mut upstream: Box<WorkSink> = Get::get(&node).unwrap();
    for value in 0..3 {
        upstream.push(Message::Data(value)).unwrap();
    }
    let mut runtime = built(node, reservations);
    // Built Input, Work, Output.
    let _ = poll(&mut runtime, 0).unwrap();
    let _ = poll(&mut runtime, 2).unwrap();
    downstream.len().unwrap()
}

/// A parent that pushes 3 messages into its edge as it is built.
struct PushingParent;

impl Threaded for PushingParent {
    type ThreadId = TestThread;
}

impl Edge<Out> for PushingParent {
    type Message = Message<usize>;
}

impl Upstream<'static> for PushingParent {
    fn build(
        self: Box<Self>,
        mut edge: edge::Sender<Message<usize>>,
        _graph: &mut Graph<'static, TestThread>,
    ) -> Result<(), Error> {
        for value in 0..3 {
            let _ = edge.try_push(Message::Data(value))?;
        }
        Ok(())
    }
}

/// Same, with the 3 messages from a parent's edge.
fn delivered_from_a_parent_in_one_round(budget: Budget) -> usize {
    let mut reservations = Reservations::new();
    let options = Options {
        bound: None,
        budget,
    };
    let mut node = PushingParent
        .via(Line::<
            _,
            _,
            LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>,
        >::with_options(
            mock_factory(), &mut reservations, options
        ))
        .unwrap()
        .output();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let mut runtime = built(node, reservations);
    // The parent's edge closed as it was built: draining it all ends in Closed.
    let _ = poll(&mut runtime, 0);
    let _ = poll(&mut runtime, 2);
    downstream.len().unwrap()
}

#[test]
fn a_built_parented_node_uses_its_budget() {
    assert_eq!(delivered_from_a_parent_in_one_round(Budget::default()), 3);
    let input = Budget::default().input(NonZeroUsize::MIN);
    assert_eq!(delivered_from_a_parent_in_one_round(input), 1);
    let output = Budget::default().output(NonZeroUsize::MIN);
    assert_eq!(delivered_from_a_parent_in_one_round(output), 1);
}

#[test]
fn the_built_node_uses_its_input_budget() {
    let one = Budget::default().input(NonZeroUsize::MIN);
    assert_eq!(delivered_in_one_round(Budget::default()), 3);
    assert_eq!(delivered_in_one_round(one), 1);
}

#[test]
fn the_built_node_uses_its_output_budget() {
    let one = Budget::default().output(NonZeroUsize::MIN);
    assert_eq!(delivered_in_one_round(one), 1);
}

/// Pushes 3 through `upstream`, builds `node`, polls Input then Output once.
fn one_round(
    node: impl GraphBuilder<'static, TestThread>,
    mut upstream: Box<WorkSink>,
    reservations: Reservations<TestThread>,
) {
    for value in 0..3 {
        upstream.push(Message::Data(value)).unwrap();
    }
    let mut runtime = built(node, reservations);
    let _ = poll(&mut runtime, 0).unwrap();
    let _ = poll(&mut runtime, 2).unwrap();
}

/// Options survive the other transition orders: output before input, and a direct sink.
#[test]
fn options_survive_output_first_and_a_sink() {
    let one = Options {
        bound: None,
        budget: Budget::default().output(NonZeroUsize::MIN),
    };

    let mut reservations = Reservations::new();
    let mut node =
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::with_options(
            mock_factory(),
            &mut reservations,
            one,
        )
        .output()
        .input();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let upstream = Get::get(&node).unwrap();
    one_round(node, upstream, reservations);
    assert_eq!(downstream.len().unwrap(), 1);

    let mut reservations = Reservations::new();
    let downstream = Receiver::new();
    let node =
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::with_options(
            mock_factory(),
            &mut reservations,
            one,
        )
        .input()
        .sink(downstream.sender());
    let upstream = Get::get(&node).unwrap();
    one_round(node, upstream, reservations);
    assert_eq!(downstream.len().unwrap(), 1);
}

// The input slot is reserved at mint

#[test]
fn a_minted_node_never_built_leaves_its_slot_empty() {
    let mut reservations = Reservations::new();
    let _orphan = deferred!(&mut reservations);
    match reservations.local::<'static>().finish() {
        Err(e) => assert!(e.to_string().contains("slot 0 is empty"), "{e}"),
        Ok(_) => panic!("an unbuilt node's reserved slot must fail the build"),
    }
}

#[test]
fn nodes_wired_out_of_mint_order_fill_every_slot() {
    let mut reservations = Reservations::new();
    let first = deferred!(&mut reservations);
    let second = deferred!(&mut reservations).input();
    let first = MockParent.via(first).unwrap().output();
    let mut graph = reservations.local();
    GraphBuilder::build(Box::new(second), &mut graph).unwrap();
    // The parented input lands in the slot reserved at mint, before `second`'s.
    GraphBuilder::build(Box::new(first), &mut graph).unwrap();
    let (runtime, _) = graph.finish().unwrap();
    assert_eq!(runtime.nodes.len(), 6);
}

thread_local! {
    /// The wakers that the last routine was built with. A factory is [Send] and they are not, so it
    /// can't hand them out itself.
    static WAKERS: RefCell<Option<Wakers>> = const { RefCell::new(None) };
}

/// The routine's wakers wake the phase they are named for, and so do those of the phases, which pass
/// a Flush on from one to the next.
#[test]
fn each_waker_wakes_its_own_phase() {
    let mut reservations = Reservations::new();
    let node =
        Line::<_, _, LineConstraint<usize, usize, Trackable<&'static str>, TestThread, _>>::deferred(
            |wakers: Wakers| {
                WAKERS.set(Some(Wakers {
                    input: wakers.input.clone(),
                    work: wakers.work.clone(),
                    output: wakers.output.clone(),
                }));
                MockLine::new(wakers)
            },
            &mut reservations,
        )
        .input();
    let mut upstream: Box<WorkSink> = Get::get(&node).unwrap();
    let mut graph = reservations.local();
    GraphBuilder::build(Box::new(node), &mut graph).unwrap();
    let (mut runtime, mut consumer) = graph.finish().unwrap();
    let wakers = WAKERS.take().unwrap();
    let (input, work, output) = (0, 1, 2);
    consumer.woken();

    wakers.input.wake();
    assert_eq!(consumer.woken(), [input]);
    wakers.work.wake.local.wake();
    assert_eq!(consumer.woken(), [work]);
    wakers.output.wake();
    assert_eq!(consumer.woken(), [output]);

    upstream.push(Message::Flush("f".into())).unwrap();
    assert_eq!(consumer.woken(), [input]);
    let _ = poll(&mut runtime, input).unwrap();
    assert_eq!(consumer.woken(), [work]);
    let _ = poll(&mut runtime, work).unwrap();
    assert_eq!(consumer.woken(), [output]);
    let _ = poll(&mut runtime, output).unwrap();
    let mut woken = consumer.woken();
    woken.sort();
    assert_eq!(woken, [input, work]);
}
