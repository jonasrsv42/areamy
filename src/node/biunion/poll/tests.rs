//! Node tests: GraphBuilder::build, Upstream::build, and typestate transitions.

use super::builder::Options;
use super::node::Biunion;
use super::types::{BiunionConstraint, Types};
use crate::biunion::Inputs;
use crate::biunion::{Left, Right};
use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::fatal;
use crate::graph::{Edge, Get, Out, Receivable, TryPushable};
use crate::message::Message;
use crate::node::biunion::poll::routine::tests::MockBiunion;
use crate::poll::context::mock::noop_context;
use crate::poll::edge::{self, Async, Deferred, InputKind, OutputKind};
use crate::poll::graph::Runtime;
use crate::poll::graph::{Graph, GraphBuilder, Reservations};
use crate::poll::traits::Upstream;
use crate::poll::{Budget, Wakers};
use crate::thread::{ThreadId, Threaded};
use crate::wake::LocalWaker;
use crate::wake::mock::noop_local_waker;
use crate::{At, Pushable, Pushes, Trackable, Via, work};
use core::cell::RefCell;
use core::num::NonZeroUsize;

crate::thread_id!(TestThread);

type WorkSink = work::DynSink<'static, Message<usize>>;

fn mock_factory() -> impl FnOnce(Wakers<Inputs<LocalWaker>>) -> MockBiunion + Send {
    |wakers| MockBiunion::new(wakers)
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

/// Macro to create a deferred biunion node with correct type annotation.
macro_rules! deferred {
    ($reservations:expr) => {
        Biunion::<
            _,
            _,
            _,
            BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
        >::deferred(mock_factory(), $reservations)
    };
}

/// Checked by the compiler, never run: no bound on the data, so none a same-thread node must meet.
/// The node crosses to its thread; its messages don't.
#[expect(dead_code)]
fn same_thread_data_need_not_be_send<'params, T: Types<'params>>() {
    fn builds<'params, ThreadIdType: ThreadId, N: GraphBuilder<'params, ThreadIdType>>() {}
    fn owned<'params, N: Upstream<'params>>() {}
    builds::<T::ThreadId, Biunion<'params, Async, Async, Deferred, T>>();
    owned::<Biunion<'params, Async, Async, Deferred, T>>();
}

/// `node` with a [MockParent] on its left.
fn owned_left<RightKind: InputKind, OutKind: OutputKind, T>(
    node: Biunion<'static, Deferred, RightKind, OutKind, T>,
) -> Biunion<'static, Async, RightKind, OutKind, T>
where
    T: Types<'static, Left = usize, Signal = Trackable<&'static str>, ThreadId = TestThread>,
{
    MockParent.via(node.at(Left)).unwrap()
}

/// `node` with a [MockParent] on its right.
fn owned_right<LeftKind: InputKind, OutKind: OutputKind, T>(
    node: Biunion<'static, LeftKind, Deferred, OutKind, T>,
) -> Biunion<'static, LeftKind, Async, OutKind, T>
where
    T: Types<'static, Right = usize, Signal = Trackable<&'static str>, ThreadId = TestThread>,
{
    MockParent.via(node.at(Right)).unwrap()
}

/// Builds a node connected in one of the ways that end the graph.
#[track_caller]
fn builds<N: GraphBuilder<'static, TestThread>>(
    node: impl FnOnce(&mut Reservations<TestThread>) -> N,
) {
    let mut reservations = Reservations::new();
    let node = node(&mut reservations);
    assert_eq!(built(node, reservations).nodes.len(), 4);
}

/// The same for a node that another one owns.
#[track_caller]
fn builds_as_parent<N>(node: impl FnOnce(&mut Reservations<TestThread>) -> N)
where
    N: Upstream<'static, Message = Message<usize>, ThreadId = TestThread>,
{
    let mut reservations = Reservations::new();
    let node = node(&mut reservations);
    assert_eq!(built_as_parent(node, reservations).0.nodes.len(), 4);
}

/// Every kind of input on either side, connected in any order.
#[test]
fn a_biunion_builds_however_it_is_connected() {
    // One way per line: left then right, or right then left, and the output before or after.
    builds(|r| deferred!(r).at(Left).input().at(Right).input());
    builds(|r| deferred!(r).at(Left).input().at(Right).input().output());
    builds(|r| deferred!(r).output().at(Right).input().at(Left).input());

    builds(|r| owned_left(deferred!(r)).at(Right).input());
    builds(|r| owned_left(deferred!(r)).at(Right).input().output());
    builds(|r| owned_right(deferred!(r).at(Left).input()));
    builds(|r| owned_right(deferred!(r).at(Left).input()).output());
    builds(|r| owned_right(deferred!(r)).at(Left).input().output());

    builds(|r| owned_right(owned_left(deferred!(r))));
    builds(|r| owned_right(owned_left(deferred!(r))).output());
    builds(|r| owned_left(owned_right(deferred!(r))).output());
    builds(|r| owned_right(owned_left(deferred!(r).output())));

    builds_as_parent(|r| deferred!(r).at(Left).input().at(Right).input());
    builds_as_parent(|r| owned_left(deferred!(r)).at(Right).input());
    builds_as_parent(|r| owned_right(deferred!(r).at(Left).input()));
    builds_as_parent(|r| owned_right(owned_left(deferred!(r))));
}

#[test]
fn a_parent_that_fails_to_build_fails_the_biunion() {
    fails_to_build(|reservations| {
        let node = FailingParent.via(deferred!(reservations).at(Left)).unwrap();
        node.at(Right).input()
    });
    fails_to_build(|reservations| {
        let node = FailingParent
            .via(deferred!(reservations).at(Right))
            .unwrap();
        node.at(Left).input()
    });
}

/// Its owner's edge gets what it outputs, at most its output budget per poll.
#[test]
fn an_owned_biunion_feeds_its_owner_within_its_budget() {
    let mut reservations = Reservations::new();
    let options = Options {
        budget: Budget::default().output(NonZeroUsize::MIN),
        ..Options::default()
    };
    let node = Biunion::<
        _,
        _,
        _,
        BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
    >::with_options(mock_factory(), &mut reservations, options)
    .at(Left)
    .input()
    .at(Right)
    .input();
    let mut left: Box<WorkSink> = Get::<WorkSink, Left>::get(&node).unwrap();
    for value in 0..3 {
        left.push(Message::Data(value)).unwrap();
    }
    let (mut runtime, mut owner) = built_as_parent(node, reservations);
    // Built Left, Right, Work, Output.
    let _ = poll(&mut runtime, 0).unwrap();
    let _ = poll(&mut runtime, 3).unwrap();
    assert_eq!(owner.try_recv().unwrap(), Some(Message::Data(0)));
    assert_eq!(owner.try_recv().unwrap(), None);
}

#[test]
fn a_minted_biunion_never_built_leaves_its_slots_empty() {
    let mut reservations = Reservations::new();
    let _orphan = deferred!(&mut reservations);
    match reservations.local::<'static>().finish() {
        Err(e) => assert!(e.to_string().contains("slot 0 is empty"), "{e}"),
        Ok(_) => panic!("an unbuilt biunion's reserved slots must fail the build"),
    }
}

#[test]
fn inputs_build_into_the_slots_reserved_at_mint() {
    let mut reservations = Reservations::new();
    let first = deferred!(&mut reservations);
    let second = deferred!(&mut reservations)
        .at(Left)
        .input()
        .at(Right)
        .input();
    // `first`'s sides resolve after `second` exists: one Async, one Sync.
    let first = MockParent.via(first.at(Right)).unwrap().at(Left).input();
    let mut graph = reservations.local();
    GraphBuilder::build(Box::new(second), &mut graph).unwrap();
    // Left and right reserved first (0, 1); work and output made at build.
    GraphBuilder::build(Box::new(first), &mut graph).unwrap();
    let (runtime, _) = graph.finish().unwrap();
    assert_eq!(runtime.nodes.len(), 8);
}

/// After 3 pushes into Left, one Left poll and one Output poll: what reached downstream.
fn delivered_in_one_round(budget: Budget) -> usize {
    let mut reservations = Reservations::new();
    let options = Options {
        budget,
        ..Options::default()
    };
    let mut node = Biunion::<
        _,
        _,
        _,
        BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
    >::with_options(mock_factory(), &mut reservations, options)
    .at(Left)
    .input()
    .at(Right)
    .input()
    .output();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let mut left: Box<WorkSink> = Get::<WorkSink, Left>::get(&node).unwrap();
    for value in 0..3 {
        left.push(Message::Data(value)).unwrap();
    }
    let mut runtime = built(node, reservations);
    // Built Left, Right, Work, Output.
    let _ = poll(&mut runtime, 0).unwrap();
    let _ = poll(&mut runtime, 3).unwrap();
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

/// Same, with Left's 3 messages from a parent: the parented build path.
fn delivered_from_a_parent_in_one_round(budget: Budget) -> usize {
    let mut reservations = Reservations::new();
    let options = Options {
        budget,
        ..Options::default()
    };
    let node = Biunion::<
        _,
        _,
        _,
        BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
    >::with_options(mock_factory(), &mut reservations, options);
    let node = PushingParent.via(node.at(Left)).unwrap();
    let mut node = MockParent.via(node.at(Right)).unwrap().output();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let mut runtime = built(node, reservations);
    // Built Left, Right, Work, Output. Left's edge closed as its parent was built.
    let _ = poll(&mut runtime, 0);
    let _ = poll(&mut runtime, 3);
    downstream.len().unwrap()
}

#[test]
fn the_built_parented_biunion_uses_its_budget() {
    assert_eq!(delivered_from_a_parent_in_one_round(Budget::default()), 3);
    let input = Budget::default().input(NonZeroUsize::MIN);
    assert_eq!(delivered_from_a_parent_in_one_round(input), 1);
    let output = Budget::default().output(NonZeroUsize::MIN);
    assert_eq!(delivered_from_a_parent_in_one_round(output), 1);
}

/// A side that spends its input budget with messages left wakes its own slot for the rest,
/// never the other side's: the build hands each Input phase its own waker.
#[test]
fn a_side_out_of_budget_wakes_its_own_slot() {
    let mut reservations = Reservations::new();
    let options = Options {
        budget: Budget::default().input(NonZeroUsize::MIN),
        ..Options::default()
    };
    let mut node = Biunion::<
        _,
        _,
        _,
        BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
    >::with_options(mock_factory(), &mut reservations, options)
    .at(Left)
    .input()
    .at(Right)
    .input()
    .output();
    let downstream = Receiver::new();
    node.pushes(&downstream).unwrap();
    let mut left: Box<WorkSink> = Get::<WorkSink, Left>::get(&node).unwrap();
    let mut right: Box<WorkSink> = Get::<WorkSink, Right>::get(&node).unwrap();
    for value in 0..3 {
        left.push(Message::Data(value)).unwrap();
        right.push(Message::Data(value)).unwrap();
    }
    let mut graph = reservations.local();
    Box::new(node).build(&mut graph).unwrap();
    let (mut runtime, mut consumer) = graph.finish().unwrap();
    // Built Left, Right, Work, Output; past their first polls.
    let (left_id, right_id) = (0, 1);
    consumer.woken();

    let _ = poll(&mut runtime, left_id).unwrap();
    let after_left = consumer.woken();
    assert!(after_left.contains(&left_id), "{after_left:?}");
    assert!(!after_left.contains(&right_id), "{after_left:?}");

    let _ = poll(&mut runtime, right_id).unwrap();
    let after_right = consumer.woken();
    assert!(after_right.contains(&right_id), "{after_right:?}");
    assert!(!after_right.contains(&left_id), "{after_right:?}");
}

#[test]
fn the_built_biunion_uses_its_budget() {
    assert_eq!(delivered_in_one_round(Budget::default()), 3);
    let input = Budget::default().input(NonZeroUsize::MIN);
    assert_eq!(delivered_in_one_round(input), 1);
    let output = Budget::default().output(NonZeroUsize::MIN);
    assert_eq!(delivered_in_one_round(output), 1);
}

thread_local! {
    /// The wakers that the last routine was built with. A factory is [Send] and they are not, so it
    /// can't hand them out itself.
    static WAKERS: RefCell<Option<Wakers<Inputs<LocalWaker>>>> = const { RefCell::new(None) };
}

/// The routine's wakers wake the phase they are named for, and so do those of the phases, which pass
/// a Flush from either side on from one to the next.
#[test]
fn each_waker_wakes_its_own_phase() {
    let mut reservations = Reservations::new();
    let node = Biunion::<
        _,
        _,
        _,
        BiunionConstraint<usize, usize, usize, Trackable<&'static str>, TestThread, _>,
    >::deferred(
        |wakers: Wakers<Inputs<LocalWaker>>| {
            WAKERS.set(Some(Wakers {
                input: Inputs {
                    left: wakers.input.left.clone(),
                    right: wakers.input.right.clone(),
                },
                work: wakers.work.clone(),
                output: wakers.output.clone(),
            }));
            MockBiunion::new(wakers)
        },
        &mut reservations,
    )
    .at(Left)
    .input()
    .at(Right)
    .input();
    let mut to_left: Box<WorkSink> = Get::<WorkSink, Left>::get(&node).unwrap();
    let mut to_right: Box<WorkSink> = Get::<WorkSink, Right>::get(&node).unwrap();
    let mut graph = reservations.local();
    GraphBuilder::build(Box::new(node), &mut graph).unwrap();
    let (mut runtime, mut consumer) = graph.finish().unwrap();
    let wakers = WAKERS.take().unwrap();
    let (left, right, work, output) = (0, 1, 2, 3);
    consumer.woken();

    wakers.input.left.wake();
    assert_eq!(consumer.woken(), [left]);
    wakers.input.right.wake();
    assert_eq!(consumer.woken(), [right]);
    wakers.work.wake.local.wake();
    assert_eq!(consumer.woken(), [work]);
    wakers.output.wake();
    assert_eq!(consumer.woken(), [output]);

    for (side, upstream) in [(left, &mut to_left), (right, &mut to_right)] {
        upstream.push(Message::Flush("f".into())).unwrap();
        assert_eq!(consumer.woken(), [side]);
        let _ = poll(&mut runtime, side).unwrap();
        assert_eq!(consumer.woken(), [work]);
        let _ = poll(&mut runtime, work).unwrap();
        assert_eq!(consumer.woken(), [output]);
        let _ = poll(&mut runtime, output).unwrap();
        let mut woken = consumer.woken();
        woken.sort();
        assert_eq!(woken, [left, right, work]);
    }
}
