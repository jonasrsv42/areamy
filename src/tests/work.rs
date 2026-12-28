//! What every work node promises, checked on the line, the biunion and the bifurcation alike.

use crate::edge::sync::Receiver;
use crate::edge::sync::tests::is_closed;
use crate::error::Error;
use crate::graph::{self, Add, Get, Multiplicity, Pushable, Unary};
use crate::message::Message;
use crate::node::{bifurcation, biunion};
use crate::signal::Trackable;
use crate::tests::support::ends;
use crate::thread::fixtures::{self, fails};
use crate::thread::{DefaultThread, Threaded};
use crate::work::{self, DynSink, Workable};
use crate::{BifurcationRoutine, BiunionRoutine, LineRoutine, closed, fatal};
use alloc::collections::VecDeque;
use core::num::NonZeroUsize;
use core::time::Duration;
use std::thread;

type Msg = Message<usize, Trackable<&'static str>>;
type Sink = DynSink<'static, Msg>;
type Work = dyn Workable<ThreadId = DefaultThread>;

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    Line,
    Biunion,
    Bifurcation,
}

/// Every input of every kind.
const INPUTS: [(Kind, usize); 4] = [
    (Kind::Line, 0),
    (Kind::Biunion, 0),
    (Kind::Biunion, 1),
    (Kind::Bifurcation, 0),
];

/// Each round pushes one message, a signal goes behind the data in front of it, only a Flush
/// flushes, and the round that finds every input closed closes the outputs. A biunion takes
/// everything from its left first.
#[test]
fn each_round_pushes_the_next_message_in_order() {
    let data = Message::Data;
    let flushed = data(FLUSHED);
    let (marker, flush): (Msg, Msg) = (Message::Marker("m".into()), Message::Flush("f".into()));
    for kind in [Kind::Line, Kind::Biunion, Kind::Bifurcation] {
        let (mut node, mut inputs, outputs) = wired(kind, Repeat::default());
        let mut expected = Vec::new();
        for (input, sink) in inputs.iter_mut().enumerate() {
            let (one, two) = (data(10 * input), data(10 * input + 1));
            for message in [&one, &two, &marker, &flush] {
                sink.push(message.clone()).unwrap();
            }
            expected.extend(
                [&one, &one, &two, &two, &marker, &flushed, &flushed, &flush].map(Msg::clone),
            );
        }
        drop(inputs);

        for message in expected {
            node.work().unwrap();
            for output in &outputs {
                let pushed = [output.poll().unwrap(), output.poll().unwrap()];
                assert_eq!(pushed, [Some(message.clone()), None], "{kind:?}");
            }
        }
        assert!(is_closed(node.work()), "{kind:?}");
        assert!(all_closed(&outputs), "{kind:?}");
    }
}

/// A node with nothing to do sleeps until an input gets a message or the last one closes.
#[test]
fn an_idle_node_waits_for_any_input_or_the_close() {
    ends(|| {
        for (kind, input) in INPUTS {
            let (mut node, mut others, outputs) = wired(kind, Repeat::default());
            let mut fed = others.remove(input);
            // Long enough for a node that spins to ask over and over.
            let idle = || thread::sleep(Duration::from_millis(20));
            for value in [1, 2] {
                let feeding = thread::spawn(move || {
                    idle();
                    fed.push(Message::Data(value)).unwrap();
                    fed
                });
                for _ in 0..2 {
                    node.work().unwrap();
                    for output in &outputs {
                        let pushed = output.poll().unwrap();
                        assert_eq!(pushed, Some(Message::Data(value)), "{kind:?}");
                    }
                }
                fed = feeding.join().unwrap();
                // The second time the other side of a biunion is closed.
                others.clear();
            }
            thread::spawn(move || {
                idle();
                drop(fed);
            });
            assert!(is_closed(node.work()), "{kind:?}");
            assert!(all_closed(&outputs), "{kind:?}");
        }
    });
}

/// An error from any call of the routine is what the round returns, `Closed` too, and it leaves the
/// outputs open.
#[test]
fn a_routines_error_ends_the_round() {
    let fails: [fn() -> Error; 2] = [|| fatal!("routine broke"), || closed!()];
    for (kind, input) in INPUTS {
        for at in [Call::Send, Call::Flush, Call::Next(0), Call::Next(1)] {
            if at == Call::Next(1) && kind != Kind::Bifurcation {
                continue;
            }
            for fail in fails {
                let (mut node, mut inputs, outputs) = wired(kind, Repeat::failing(at, fail));
                inputs[input].push(Message::Data(1)).unwrap();
                inputs[input].push(Message::Flush("f".into())).unwrap();
                // Closed, so that a node which misses the error ends instead of waiting.
                drop(inputs);

                let error = node.work().unwrap_err();
                assert_eq!(error.is_closed(), fail().is_closed(), "{kind:?} {at:?}");
                for output in &outputs {
                    assert_eq!(output.poll().unwrap(), None, "{kind:?} {at:?}");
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
        for (kind, closed) in [
            (Kind::Line, 0),
            (Kind::Biunion, 0),
            (Kind::Bifurcation, 0),
            (Kind::Bifurcation, 1),
        ] {
            // The third round is refused, and its message held.
            for rounds in [0, 3] {
                let (mut node, mut inputs, outputs) = wired(kind, Repeat::default());
                inputs[0].push(Message::Data(1)).unwrap();
                inputs[0].push(Message::Data(2)).unwrap();
                for _ in 0..rounds {
                    node.work().unwrap();
                }
                outputs[closed].close().unwrap();
                // Room in the other output, where the round would wait otherwise.
                for other in &outputs {
                    let _ = other.poll();
                }
                assert!(is_closed(node.work()), "{kind:?} {closed} {rounds}");
            }
        }
    })
}

/// A node with an empty input runs all of its parents, whichever side they are on, and ends with the
/// error of one that fails.
#[test]
fn a_parent_is_worked_and_its_error_ends_the_round() {
    /// A parent that never has anything to push.
    struct Quiet(usize);

    impl graph::Node for Quiet {}

    impl Threaded for Quiet {
        type ThreadId = DefaultThread;
    }

    impl Workable for Quiet {
        fn work(&mut self) -> Result<(), Error> {
            self.0 += 1;
            assert!(self.0 < 10, "only this parent gets worked");
            Ok(())
        }
    }

    /// Gives the node two parents at an open input, of which the second fails.
    #[track_caller]
    fn check<Side: Multiplicity>(
        mut node: impl Workable + Add<Work, Side> + Get<Sink, Side>,
        _: Side,
    ) {
        let _open = node.get().unwrap();
        node.add(Box::new(Quiet(0))).unwrap();
        node.add(Box::new(fixtures::node(fails))).unwrap();
        let error = node.work().unwrap_err();
        assert!(error.to_string().contains("work failed"), "{error}");
    }

    ends(|| {
        check(work::Line::of(Repeat::default()), Unary);
        check(work::Biunion::of(Repeat::default()), biunion::Left);
        check(work::Biunion::of(Repeat::default()), biunion::Right);
        check(work::Bifurcation::of(Repeat::default()), Unary);
    });
}

// ---- the nodes and their routine ----

/// A node with raw edges into and out of it, so that a test runs it round by round. Each edge out
/// has room for two messages.
fn wired(kind: Kind, routine: Repeat) -> (Box<Work>, Vec<Box<Sink>>, Vec<Receiver<Msg>>) {
    let edge = || Receiver::bounded(NonZeroUsize::new(2).unwrap());
    let (left, right) = (edge(), edge());
    let sink = |output: &Receiver<Msg>| -> Box<Sink> { Box::new(output.sender()) };
    match kind {
        Kind::Line => {
            let mut node = work::Line::of(routine);
            node.add(sink(&left)).unwrap();
            let input = node.get().unwrap();
            (Box::new(node), vec![input], vec![left])
        }
        Kind::Biunion => {
            let mut node = work::Biunion::of(routine);
            node.add(sink(&left)).unwrap();
            let inputs = vec![
                Get::<_, biunion::Left>::get(&node).unwrap(),
                Get::<_, biunion::Right>::get(&node).unwrap(),
            ];
            (Box::new(node), inputs, vec![left])
        }
        Kind::Bifurcation => {
            let mut node = work::Bifurcation::of(routine);
            Add::<_, bifurcation::Left>::add(&mut node, sink(&left)).unwrap();
            Add::<_, bifurcation::Right>::add(&mut node, sink(&right)).unwrap();
            let input = node.get().unwrap();
            (Box::new(node), vec![input], vec![left, right])
        }
    }
}

fn all_closed(outputs: &[Receiver<Msg>]) -> bool {
    outputs.iter().all(|output| is_closed(output.poll()))
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(super) enum Call {
    Send,
    Flush,
    /// Asking for the output with this number.
    Next(usize),
}

/// What [Repeat] gives when it is flushed.
const FLUSHED: usize = 99;

/// Gives each input twice to every output. What the node did not take by the next input is lost.
#[derive(Default)]
pub(super) struct Repeat {
    outputs: [VecDeque<usize>; 2],
    /// How often the node asked for output since the last input.
    asked: usize,
    /// The call that fails, and the error it makes.
    fails: Option<(Call, fn() -> Error)>,
}

impl Repeat {
    /// Fails the call `at` with the error `fail` makes, and gives no output.
    pub(super) fn failing(at: Call, fail: fn() -> Error) -> Self {
        Repeat {
            fails: Some((at, fail)),
            ..Self::default()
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
        self.asked = 0;
        if self.fails.is_none() {
            self.outputs = [[value; 2].into(), [value; 2].into()];
        }
        Ok(())
    }

    fn take(&mut self, output: usize) -> Result<Option<usize>, Error> {
        self.reach(Call::Next(output))?;
        self.asked += 1;
        assert!(self.asked < 20, "the node spins");
        Ok(self.outputs[output].pop_front())
    }
}

impl LineRoutine<usize, usize> for Repeat {}
impl BiunionRoutine<usize, usize, usize> for Repeat {}
impl BifurcationRoutine<usize, usize, usize> for Repeat {}

impl<Side: Multiplicity> crate::Send<usize, Side> for Repeat {
    fn send(&mut self, value: usize) -> Result<(), Error> {
        self.give(Call::Send, value)
    }
}

impl crate::Flush for Repeat {
    fn flush(&mut self) -> Result<(), Error> {
        self.give(Call::Flush, FLUSHED)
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
