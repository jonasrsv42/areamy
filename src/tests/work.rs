//! What every work node promises, checked on the line, the biunion and the bifurcation alike.

use crate::edge::sync::Receiver;
use crate::edge::sync::tests::join_within;
use crate::error::Error;
use crate::graph::{Add, Closeable, Get, Pushable};
use crate::message::Message;
use crate::node::{bifurcation, biunion};
use crate::signal::Trackable;
use crate::tests::support::ends;
use crate::thread::{DefaultThread, Threaded};
use crate::work::{
    Bifurcation, BifurcationConstraint, Biunion, BiunionConstraint, DynSink, Line, LineConstraint,
    Workable,
};
use crate::{At, closed, fatal, graph};
use crate::{BifurcationRoutine, BiunionRoutine, LineRoutine};
use alloc::collections::VecDeque;
use alloc::sync::Arc;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicUsize, Ordering};
use core::time::Duration;
use std::thread;

type Signal = Trackable<&'static str>;
type Msg = Message<usize, Signal>;
type Sink = Box<DynSink<'static, Msg>>;
type Parent = Box<dyn Workable<ThreadId = DefaultThread>>;

// ---- one node of each kind over the same routine ----

#[derive(Clone, Copy, Debug)]
pub(super) enum Kind {
    Line,
    Biunion,
    Bifurcation,
}

const KINDS: [Kind; 3] = [Kind::Line, Kind::Biunion, Kind::Bifurcation];

/// A work node with raw edges into and out of it, so that a test runs it round by round.
struct Node {
    node: Box<dyn Owner>,
    inputs: Vec<Sink>,
    outputs: Vec<Receiver<Msg>>,
}

impl Kind {
    fn inputs(self) -> usize {
        match self {
            Kind::Line | Kind::Bifurcation => 1,
            Kind::Biunion => 2,
        }
    }

    fn outputs(self) -> usize {
        match self {
            Kind::Line | Kind::Biunion => 1,
            Kind::Bifurcation => 2,
        }
    }

    /// `bound` is that of the edges out of the node.
    fn over(self, routine: Repeat, bound: Option<NonZeroUsize>) -> Node {
        let outputs: Vec<Receiver<Msg>> = (0..self.outputs())
            .map(|_| bound.map_or_else(Receiver::new, Receiver::bounded))
            .collect();
        let sink = |output: usize| -> Sink { Box::new(outputs[output].sender()) };
        type T = DefaultThread;
        let (node, inputs): (Box<dyn Owner>, _) = match self {
            Kind::Line => {
                let mut node: Line<LineConstraint<_, _, Signal, T, Repeat>> = Line::of(routine);
                Add::add(&mut node, sink(0)).unwrap();
                let inputs = vec![Get::get(&node).unwrap()];
                (Box::new(node), inputs)
            }
            Kind::Biunion => {
                let mut node: Biunion<BiunionConstraint<_, _, _, Signal, T, Repeat>> =
                    Biunion::of(routine);
                Add::add(&mut node, sink(0)).unwrap();
                let left = Get::get(&node.at_ref(biunion::Left)).unwrap();
                let right = Get::get(&node.at_ref(biunion::Right)).unwrap();
                (Box::new(node), vec![left, right])
            }
            Kind::Bifurcation => {
                let mut node: Bifurcation<BifurcationConstraint<_, _, _, Signal, T, Repeat>> =
                    Bifurcation::of(routine);
                Add::add(&mut node.at_mut(bifurcation::Left), sink(0)).unwrap();
                Add::add(&mut node.at_mut(bifurcation::Right), sink(1)).unwrap();
                let inputs = vec![Get::get(&node).unwrap()];
                (Box::new(node), inputs)
            }
        };
        Node {
            node,
            inputs,
            outputs,
        }
    }
}

/// A work node that can be given a parent at its input number `input`.
trait Owner: Workable<ThreadId = DefaultThread> {
    fn own(&mut self, input: usize, parent: Parent);
}

impl Owner for Line<'static, LineConstraint<usize, usize, Signal, DefaultThread, Repeat>> {
    fn own(&mut self, _: usize, parent: Parent) {
        Add::add(self, parent).unwrap();
    }
}

impl Owner
    for Biunion<'static, BiunionConstraint<usize, usize, usize, Signal, DefaultThread, Repeat>>
{
    fn own(&mut self, input: usize, parent: Parent) {
        match input {
            0 => Add::add(&mut self.at_mut(biunion::Left), parent).unwrap(),
            _ => Add::add(&mut self.at_mut(biunion::Right), parent).unwrap(),
        }
    }
}

impl Owner
    for Bifurcation<
        'static,
        BifurcationConstraint<usize, usize, usize, Signal, DefaultThread, Repeat>,
    >
{
    fn own(&mut self, _: usize, parent: Parent) {
        Add::add(self, parent).unwrap();
    }
}

fn is_closed<T>(result: Result<T, Error>) -> bool {
    matches!(result, Err(error) if error.is_closed())
}

// ---- the routine ----

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Call {
    Send,
    Flush,
    /// Asking for the output with this number.
    Next(usize),
}

/// What [Repeat] gives when it is flushed.
const FLUSHED: usize = 99;

/// Gives each input `copies` times to every output, or fails. Panics if it gets more before it was
/// drained, which the [LineRoutine] contract rules out.
pub(super) struct Repeat {
    outputs: Vec<VecDeque<usize>>,
    /// Whether each output gave `None` since the last input.
    drained: Vec<bool>,
    /// How often the node asked for output.
    asked: Arc<AtomicUsize>,
    copies: usize,
    /// The call that fails, and the error it makes.
    fails: Option<(Call, fn() -> Error)>,
}

impl Repeat {
    pub(super) fn twice(kind: Kind) -> Self {
        Repeat {
            outputs: vec![VecDeque::new(); kind.outputs()],
            drained: vec![true; kind.outputs()],
            asked: Arc::default(),
            copies: 2,
            fails: None,
        }
    }

    /// Fails the call `at` with the error `fail` makes, and gives no output.
    pub(super) fn failing(kind: Kind, at: Call, fail: fn() -> Error) -> Self {
        Repeat {
            copies: 0,
            fails: Some((at, fail)),
            ..Self::twice(kind)
        }
    }

    fn reach(&self, call: Call) -> Result<(), Error> {
        match self.fails {
            Some((at, fail)) if at == call => Err(fail()),
            _ => Ok(()),
        }
    }

    fn give(&mut self, call: Call, value: usize) -> Result<(), Error> {
        self.reach(call)?;
        assert!(self.drained.iter().all(|&drained| drained), "not drained");
        self.drained.fill(false);
        for output in &mut self.outputs {
            output.extend(core::iter::repeat_n(value, self.copies));
        }
        Ok(())
    }

    fn take(&mut self, output: usize) -> Result<Option<usize>, Error> {
        self.reach(Call::Next(output))?;
        self.asked.fetch_add(1, Ordering::SeqCst);
        let value = self.outputs[output].pop_front();
        self.drained[output] = value.is_none();
        Ok(value)
    }
}

impl LineRoutine<usize, usize> for Repeat {}
impl BiunionRoutine<usize, usize, usize> for Repeat {}
impl BifurcationRoutine<usize, usize, usize> for Repeat {}

impl crate::Send<usize> for Repeat {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(Call::Send, value)
    }
}

impl crate::Send<usize, biunion::Left> for Repeat {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(Call::Send, value)
    }
}

impl crate::Send<usize, biunion::Right> for Repeat {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(Call::Send, value)
    }
}

impl crate::Next<usize> for Repeat {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(0)
    }
}

impl crate::Next<usize, bifurcation::Left> for Repeat {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(0)
    }
}

impl crate::Next<usize, bifurcation::Right> for Repeat {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(1)
    }
}

impl crate::Flush for Repeat {
    fn flush(&mut self) -> Result<(), Error> {
        self.give(Call::Flush, FLUSHED)
    }
}

// ---- rounds and order ----

/// Each round pushes one message, a signal goes behind the data in front of it, only a Flush
/// flushes, and the round that finds every input closed closes the outputs. A biunion takes
/// everything from its left first.
#[test]
fn each_round_pushes_the_next_message_in_order() {
    for kind in KINDS {
        let mut node = kind.over(Repeat::twice(kind), None);
        let mut expected = Vec::new();
        for (input, sink) in node.inputs.iter_mut().enumerate() {
            let first = 10 * input;
            let (marker, flush): (Msg, Msg) =
                (Message::Marker("m".into()), Message::Flush("f".into()));
            for message in [
                Message::Data(first),
                Message::Data(first + 1),
                marker.clone(),
                flush.clone(),
                Message::Data(first + 2),
            ] {
                sink.push(message).unwrap();
            }
            sink.close().unwrap();
            expected.extend([first, first, first + 1, first + 1].map(Message::Data));
            expected.push(marker);
            expected.extend([FLUSHED, FLUSHED].map(Message::Data));
            expected.push(flush);
            expected.extend([first + 2, first + 2].map(Message::Data));
        }

        for message in expected {
            node.node.work().unwrap();
            for output in &node.outputs {
                assert_eq!(output.poll().unwrap(), Some(message.clone()), "{kind:?}");
                assert_eq!(output.poll().unwrap(), None, "{kind:?}: more than one");
            }
        }
        assert!(is_closed(node.node.work()), "{kind:?}");
        for output in &node.outputs {
            assert!(is_closed(output.poll()), "{kind:?}: an output stayed open");
        }
    }
}

/// A node with nothing to do sleeps until an input gets a message or the last one closes. With the
/// other side of a biunion closed it is no different.
#[test]
fn an_idle_node_waits_for_any_input_or_the_close() {
    ends(|| {
        for kind in KINDS {
            for (input, alone) in (0..kind.inputs()).flat_map(|i| [(i, false), (i, true)]) {
                let routine = Repeat::twice(kind);
                let asked = routine.asked.clone();
                let mut node = kind.over(routine, None);
                let mut others = core::mem::take(&mut node.inputs);
                let mut fed = others.remove(input);
                if alone {
                    others.clear();
                }

                let round = |mut node: Node| thread::spawn(move || (node.node.work(), node));
                let waiting = round(node);
                // Long enough for a node that spins to ask over and over.
                thread::sleep(Duration::from_millis(20));
                fed.push(Message::Data(1)).unwrap();
                let (worked, mut node) = join_within(waiting);
                worked.unwrap();
                assert!(asked.load(Ordering::SeqCst) < 10, "{kind:?} spins");
                for output in &node.outputs {
                    assert_eq!(output.poll().unwrap(), Some(Message::Data(1)), "{kind:?}");
                }
                node.node.work().unwrap();

                let waiting = round(node);
                thread::sleep(Duration::from_millis(20));
                drop((fed, others));
                let (worked, node) = join_within(waiting);
                assert!(is_closed(worked), "{kind:?}");
                for output in &node.outputs {
                    assert_eq!(output.poll().unwrap(), Some(Message::Data(1)), "{kind:?}");
                    assert!(is_closed(output.poll()), "{kind:?}: an output stayed open");
                }
            }
        }
    });
}

// ---- errors ----

/// An error from any call of the routine is what the round returns, `Closed` too. The outputs close
/// when the node is dropped, and not before.
#[test]
fn a_routines_error_ends_the_round() {
    let fails: [fn() -> Error; 2] = [|| fatal!("routine broke"), || closed!()];
    for kind in KINDS {
        let calls = [Call::Send, Call::Flush]
            .into_iter()
            .chain((0..kind.outputs()).map(Call::Next));
        for at in calls {
            for (input, fail) in
                (0..kind.inputs()).flat_map(|input| fails.map(|fail| (input, fail)))
            {
                let mut node = kind.over(Repeat::failing(kind, at, fail), None);
                node.inputs[input].push(Message::Data(1)).unwrap();
                node.inputs[input].push(Message::Flush("f".into())).unwrap();
                // Closed, so that a node which misses the error ends instead of waiting.
                node.inputs.clear();

                let error = node.node.work().unwrap_err();
                assert_eq!(error.is_closed(), fail().is_closed(), "{kind:?} {at:?}");
                for output in &node.outputs {
                    assert_eq!(output.poll().unwrap(), None, "{kind:?} {at:?}");
                }
                drop(node.node);
                for output in &node.outputs {
                    assert!(is_closed(output.poll()), "{kind:?} {at:?}");
                }
            }
        }
    }
}

/// A closed output ends the round, both when a new message goes into it and when it still owes us
/// room for a held one.
#[test]
fn a_closed_output_ends_the_round() {
    ends(|| {
        for kind in KINDS {
            for output in 0..kind.outputs() {
                for held in [false, true] {
                    let mut node = kind.over(Repeat::twice(kind), Some(NonZeroUsize::MIN));
                    node.inputs[0].push(Message::Data(1)).unwrap();
                    if held {
                        // The first fits, and the second is refused.
                        node.node.work().unwrap();
                        node.node.work().unwrap();
                    }
                    node.outputs[output].close().unwrap();
                    // Room in the other output, where the round would wait otherwise.
                    for other in &node.outputs {
                        let _ = other.poll();
                    }
                    assert!(is_closed(node.node.work()), "{kind:?} {output} {held}");
                }
            }
        }
    })
}

// ---- parents ----

/// Pushes one message in its first round and fails in the second. It must not get a third.
struct Feeding {
    into: Sink,
    rounds: usize,
}

impl graph::Node for Feeding {}

impl Threaded for Feeding {
    type ThreadId = DefaultThread;
}

impl Workable for Feeding {
    fn work(&mut self) -> Result<(), Error> {
        self.rounds += 1;
        match self.rounds {
            1 => self.into.push(Message::Data(1)),
            2 => Err(fatal!("parent broke")),
            _ => panic!("worked again after it failed"),
        }
    }
}

/// Never has anything to push.
struct Quiet {
    rounds: usize,
}

impl graph::Node for Quiet {}

impl Threaded for Quiet {
    type ThreadId = DefaultThread;
}

impl Workable for Quiet {
    fn work(&mut self) -> Result<(), Error> {
        self.rounds += 1;
        assert!(self.rounds < 10, "only this parent gets worked");
        Ok(())
    }
}

/// A node with an empty input runs all of its parents, whichever side they are on, and ends with the
/// error of one that fails.
#[test]
fn a_parent_is_worked_and_its_error_ends_the_round() {
    for kind in KINDS {
        for input in 0..kind.inputs() {
            let mut node = kind.over(Repeat::twice(kind), None);
            let into = node.inputs.remove(input);
            node.node.own(input, Box::new(Quiet { rounds: 0 }));
            node.node.own(input, Box::new(Feeding { into, rounds: 0 }));

            // The other side of a biunion stays open and empty, and waiting on it would hang.
            let (failed, node) = ends(move || {
                node.node.work().unwrap();
                node.node.work().unwrap();
                (node.node.work(), node)
            });
            assert!(
                matches!(&failed, Err(error) if error.to_string().contains("parent broke")),
                "{kind:?} {input}: {failed:?}"
            );
            for output in &node.outputs {
                assert_eq!(output.len().unwrap(), 2, "{kind:?} {input}");
            }
        }
    }
}
