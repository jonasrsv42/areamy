//! What every work node promises, checked on the line, the biunion and the bifurcation alike.

use crate::edge::sync::Receiver;
use crate::edge::sync::tests::join_within;
use crate::error::Error;
use crate::graph::{Add, Closeable, Get, Pushable};
use crate::message::Message;
use crate::node::{bifurcation, biunion};
use crate::signal::Trackable;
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

/// A routine that fits every kind of node.
trait Routine:
    LineRoutine<usize, usize>
    + BiunionRoutine<usize, usize, usize>
    + BifurcationRoutine<usize, usize, usize>
    + 'static
{
}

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
    fn over<R: Routine>(self, routine: R, bound: Option<NonZeroUsize>) -> Node {
        let outputs: Vec<Receiver<Msg>> = (0..self.outputs())
            .map(|_| bound.map_or_else(Receiver::new, Receiver::bounded))
            .collect();
        let sink = |output: usize| -> Sink { Box::new(outputs[output].sender()) };
        type T = DefaultThread;
        let (node, inputs): (Box<dyn Owner>, _) = match self {
            Kind::Line => {
                let mut node: Line<LineConstraint<_, _, Signal, T, R>> = Line::of(routine);
                Add::add(&mut node, sink(0)).unwrap();
                let inputs = vec![Get::get(&node).unwrap()];
                (Box::new(node), inputs)
            }
            Kind::Biunion => {
                let mut node: Biunion<BiunionConstraint<_, _, _, Signal, T, R>> =
                    Biunion::of(routine);
                Add::add(&mut node, sink(0)).unwrap();
                let left = Get::get(&node.at_ref(biunion::Left)).unwrap();
                let right = Get::get(&node.at_ref(biunion::Right)).unwrap();
                (Box::new(node), vec![left, right])
            }
            Kind::Bifurcation => {
                let mut node: Bifurcation<BifurcationConstraint<_, _, _, Signal, T, R>> =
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

impl<R: Routine> Owner for Line<'static, LineConstraint<usize, usize, Signal, DefaultThread, R>> {
    fn own(&mut self, _: usize, parent: Parent) {
        Add::add(self, parent).unwrap();
    }
}

impl<R: Routine> Owner
    for Biunion<'static, BiunionConstraint<usize, usize, usize, Signal, DefaultThread, R>>
{
    fn own(&mut self, input: usize, parent: Parent) {
        match input {
            0 => Add::add(&mut self.at_mut(biunion::Left), parent).unwrap(),
            _ => Add::add(&mut self.at_mut(biunion::Right), parent).unwrap(),
        }
    }
}

impl<R: Routine> Owner
    for Bifurcation<'static, BifurcationConstraint<usize, usize, usize, Signal, DefaultThread, R>>
{
    fn own(&mut self, _: usize, parent: Parent) {
        Add::add(self, parent).unwrap();
    }
}

pub(super) fn is_closed<T>(result: Result<T, Error>) -> bool {
    matches!(result, Err(error) if error.is_closed())
}

// ---- rounds and order ----

/// What [Twice] gives twice when it is flushed.
pub(super) const FLUSHED: usize = 99;

/// Gives each input twice to every output. Panics if it gets more before it was drained, which the
/// [LineRoutine] contract rules out.
pub(super) struct Twice {
    outputs: Vec<VecDeque<usize>>,
    /// Whether each output gave `None` since the last input.
    drained: Vec<bool>,
    /// How often the node asked for output.
    asked: Arc<AtomicUsize>,
}

impl Twice {
    pub(super) fn new(kind: Kind) -> Self {
        Twice {
            outputs: vec![VecDeque::new(); kind.outputs()],
            drained: vec![true; kind.outputs()],
            asked: Arc::default(),
        }
    }

    fn give(&mut self, value: usize) -> Result<(), Error> {
        assert!(self.drained.iter().all(|&drained| drained), "not drained");
        self.drained.fill(false);
        for output in &mut self.outputs {
            output.extend([value, value]);
        }
        Ok(())
    }

    fn take(&mut self, output: usize) -> Result<Option<usize>, Error> {
        self.asked.fetch_add(1, Ordering::SeqCst);
        let value = self.outputs[output].pop_front();
        self.drained[output] = value.is_none();
        Ok(value)
    }
}

impl Routine for Twice {}
impl LineRoutine<usize, usize> for Twice {}
impl BiunionRoutine<usize, usize, usize> for Twice {}
impl BifurcationRoutine<usize, usize, usize> for Twice {}

impl crate::Send<usize> for Twice {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(value)
    }
}

impl crate::Send<usize, biunion::Left> for Twice {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(value)
    }
}

impl crate::Send<usize, biunion::Right> for Twice {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(value)
    }
}

impl crate::Next<usize> for Twice {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(0)
    }
}

impl crate::Next<usize, bifurcation::Left> for Twice {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(0)
    }
}

impl crate::Next<usize, bifurcation::Right> for Twice {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.take(1)
    }
}

impl crate::Flush for Twice {
    fn flush(&mut self) -> Result<(), Error> {
        self.give(FLUSHED)
    }
}

/// Each round pushes one message, a signal goes behind the data in front of it, only a Flush
/// flushes, and the round that finds every input closed closes the outputs. A biunion takes
/// everything from its left first.
#[test]
fn each_round_pushes_the_next_message_in_order() {
    for kind in KINDS {
        let mut node = kind.over(Twice::new(kind), None);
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

/// A node with nothing to do sleeps until an input gets a message or the last one closes.
#[test]
fn an_idle_node_waits_for_any_input_or_the_close() {
    for kind in KINDS {
        for input in 0..kind.inputs() {
            let routine = Twice::new(kind);
            let asked = routine.asked.clone();
            let mut node = kind.over(routine, None);
            let mut inputs = core::mem::take(&mut node.inputs);

            let round = |mut node: Node| thread::spawn(move || (node.node.work(), node));
            let waiting = round(node);
            // Long enough for a node that spins to ask over and over.
            thread::sleep(Duration::from_millis(20));
            inputs[input].push(Message::Data(1)).unwrap();
            let (worked, mut node) = join_within(waiting);
            worked.unwrap();
            assert!(asked.load(Ordering::SeqCst) < 10, "{kind:?} spins");
            for output in &node.outputs {
                assert_eq!(output.poll().unwrap(), Some(Message::Data(1)), "{kind:?}");
            }
            node.node.work().unwrap();

            let waiting = round(node);
            thread::sleep(Duration::from_millis(20));
            drop(inputs);
            let (worked, node) = join_within(waiting);
            assert!(is_closed(worked), "{kind:?}");
            for output in &node.outputs {
                assert_eq!(output.poll().unwrap(), Some(Message::Data(1)), "{kind:?}");
                assert!(is_closed(output.poll()), "{kind:?}: an output stayed open");
            }
        }
    }
}

// ---- errors ----

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Call {
    Send,
    Flush,
    /// Asking for the output with this number.
    Next(usize),
}

/// Fails the call `at` with the error `fail` makes, and gives no output.
pub(super) struct Failing {
    pub(super) at: Call,
    pub(super) fail: fn() -> Error,
}

impl Failing {
    fn reach(&self, call: Call) -> Result<(), Error> {
        match call == self.at {
            true => Err((self.fail)()),
            false => Ok(()),
        }
    }
}

impl Routine for Failing {}
impl LineRoutine<usize, usize> for Failing {}
impl BiunionRoutine<usize, usize, usize> for Failing {}
impl BifurcationRoutine<usize, usize, usize> for Failing {}

impl crate::Send<usize> for Failing {
    fn send(&mut self, _: usize) -> Result<(), Error> {
        self.reach(Call::Send)
    }
}

impl crate::Send<usize, biunion::Left> for Failing {
    fn send(&mut self, _: usize) -> Result<(), Error> {
        self.reach(Call::Send)
    }
}

impl crate::Send<usize, biunion::Right> for Failing {
    fn send(&mut self, _: usize) -> Result<(), Error> {
        self.reach(Call::Send)
    }
}

impl crate::Next<usize> for Failing {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.reach(Call::Next(0)).map(|()| None)
    }
}

impl crate::Next<usize, bifurcation::Left> for Failing {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.reach(Call::Next(0)).map(|()| None)
    }
}

impl crate::Next<usize, bifurcation::Right> for Failing {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        self.reach(Call::Next(1)).map(|()| None)
    }
}

impl crate::Flush for Failing {
    fn flush(&mut self) -> Result<(), Error> {
        self.reach(Call::Flush)
    }
}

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
                let mut node = kind.over(Failing { at, fail }, None);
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
    for kind in KINDS {
        for output in 0..kind.outputs() {
            for held in [false, true] {
                let mut node = kind.over(Twice::new(kind), Some(NonZeroUsize::MIN));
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
            let mut node = kind.over(Twice::new(kind), None);
            let into = node.inputs.remove(input);
            node.node.own(input, Box::new(Quiet { rounds: 0 }));
            node.node.own(input, Box::new(Feeding { into, rounds: 0 }));

            // The other side of a biunion stays open and empty, and waiting on it would hang.
            let (failed, node) = join_within(thread::spawn(move || {
                node.node.work().unwrap();
                node.node.work().unwrap();
                (node.node.work(), node)
            }));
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
