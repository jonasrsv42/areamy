//! A graph with a cycle: the biunion adds 1, and the bifurcation sends it back until it is above 5.
//!
//! The way back uses `pushes`, which only lets a signal pass right behind data. Otherwise a signal
//! would travel around the loop forever. Each graph has its own thread, so that this would fail
//! instead of hang.

use crate::edge::sync::tests::join_within;
use crate::error::Error;
use crate::node::{bifurcation, biunion};
use crate::sync::Receiver;
use crate::work::{self, LineConstraint, Workable};
use crate::{
    At, BifurcationRoutine, BiunionRoutine, DefaultThread, LineIo, Message, Pushable, Pushes,
    Reads, Trackable, Via, Writes,
};
use alloc::collections::VecDeque;
use std::thread;

struct IncrementBiunion {
    output: VecDeque<usize>,
}

impl IncrementBiunion {
    fn new() -> Self {
        Self {
            output: VecDeque::new(),
        }
    }
}

impl crate::Send<usize, biunion::Left> for IncrementBiunion {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.output.push_back(message + 1);
        Ok(())
    }
}

impl crate::Send<usize, biunion::Right> for IncrementBiunion {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.output.push_back(message + 1);
        Ok(())
    }
}

impl crate::Next<usize> for IncrementBiunion {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop_front())
    }
}

impl crate::Flush for IncrementBiunion {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl BiunionRoutine<usize, usize, usize> for IncrementBiunion {}

/// Routes values > 5 to the right output (sink); values ≤ 5 to the
/// left output (back into the loop).
struct DeciderBifurcation {
    left_output: VecDeque<usize>,
    right_output: VecDeque<usize>,
}

impl DeciderBifurcation {
    fn new() -> Self {
        Self {
            left_output: VecDeque::new(),
            right_output: VecDeque::new(),
        }
    }
}

impl crate::Send<usize> for DeciderBifurcation {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        if message > 5 {
            self.right_output.push_back(message);
        } else {
            self.left_output.push_back(message);
        }
        Ok(())
    }
}

impl crate::Next<usize, bifurcation::Left> for DeciderBifurcation {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.left_output.pop_front())
    }
}

impl crate::Next<usize, bifurcation::Right> for DeciderBifurcation {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.right_output.pop_front())
    }
}

impl crate::Flush for DeciderBifurcation {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl BifurcationRoutine<usize, usize, usize> for DeciderBifurcation {}

#[test]
fn test_cycle_with_signal_policies() {
    let out = join_within(thread::spawn(|| {
        let biunion = work::Biunion::of(IncrementBiunion::new());
        let mut bifurcation = work::Bifurcation::of(DeciderBifurcation::new());

        let writer = biunion.at_ref(biunion::Right).writer().unwrap();

        // bifurcation.left → biunion.left (back-edge, FollowData)
        bifurcation
            .at_mut(bifurcation::Left)
            .pushes(&biunion.at_ref(biunion::Left))
            .unwrap();

        // The biunion feeds the bifurcation, which owns it and schedules it.
        let bifurcation = biunion.via(bifurcation).unwrap();

        let reader = bifurcation.at(bifurcation::Right).reader().unwrap();
        let mut io = LineIo::new(writer, reader);

        io.push(Message::Data(1)).unwrap();
        io.flush("hello").unwrap()
    }));
    assert_eq!(out, vec![6]);
}

#[test]
fn test_cycle_with_multiple_values() {
    let out = join_within(thread::spawn(|| {
        let biunion = work::Biunion::of(IncrementBiunion::new());
        let mut bifurcation = work::Bifurcation::of(DeciderBifurcation::new());

        let writer = biunion.at_ref(biunion::Right).writer().unwrap();

        bifurcation
            .at_mut(bifurcation::Left)
            .pushes(&biunion.at_ref(biunion::Left))
            .unwrap();

        let bifurcation = biunion.via(bifurcation).unwrap();

        let reader = bifurcation.at(bifurcation::Right).reader().unwrap();
        let mut io = LineIo::new(writer, reader);

        for i in 1..=6 {
            io.push(Message::Data(i)).unwrap();
        }
        io.flush("flush-test").unwrap()
    }));

    // Biunion prioritizes the left (feedback) input, so values 1-5 each
    // fully cycle (becoming 6) before value 6 is processed (becoming 7).
    assert_eq!(out, vec![6, 6, 6, 6, 6, 7]);
}

struct IncrementLine {
    output: VecDeque<usize>,
}

impl IncrementLine {
    fn new() -> Self {
        Self {
            output: VecDeque::new(),
        }
    }
}

impl crate::Send<usize> for IncrementLine {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.output.push_back(message + 1);
        Ok(())
    }
}

impl crate::Next<usize> for IncrementLine {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop_front())
    }
}

impl crate::Flush for IncrementLine {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl crate::node::line::LineRoutine<usize, usize> for IncrementLine {}

#[test]
fn test_cycle_with_line_node() {
    let out = join_within(thread::spawn(|| {
        let line = work::Line::of(IncrementLine::new());
        let mut bifurcation = work::Bifurcation::of(DeciderBifurcation::new());

        let writer = line.writer().unwrap();

        // Bifurcation's left pushes back (FollowData) into the line: values <= 5 cycle
        bifurcation.at_mut(bifurcation::Left).pushes(&line).unwrap();

        // The line feeds the bifurcation, which owns it and schedules it.
        let bifurcation = line.via(bifurcation).unwrap();

        let reader = bifurcation.at(bifurcation::Right).reader().unwrap();
        let mut io = LineIo::new(writer, reader);

        for i in 1..=6 {
            io.push(Message::Data(i)).unwrap();
        }
        io.flush("line-cycle-test").unwrap()
    }));

    // The expected results for line node: [6, 7, 6, 6, 6, 6]
    //
    // IMPORTANT: The line node implementation produces a different result order
    // compared to the biunion test [6, 6, 6, 6, 6, 7]. Here's why:
    //
    // 1. We push values 1-6 to the line node, queuing them for processing
    // 2. A line has a single input queue, so a value that comes back from the
    //    bifurcation waits behind the ones already in it
    // 3. In the first lap each value is incremented once:
    //    - 1-4 become 2-5 and go back into the queue
    //    - 5 becomes 6 and 6 becomes 7, and both are sent to output
    //      (the 6 and the 7 that open our result)
    // 4. The remaining values keep cycling, one increment per lap:
    //    - Each cycles until exceeding 5 (becoming 6)
    //    - Each produces a 6 in the output
    //
    // In contrast, the biunion node test produces [6, 6, 6, 6, 6, 7] because:
    // - Biunion prioritizes the left input (feedback loop) over the right input
    // - Each value from 1-5 is fully processed (cycling until >5) before
    //   the next value from the right input is taken
    // - This means all of values 1-5 complete their cycles before value 6
    //   is processed, resulting in five 6's followed by one 7
    //
    // Key Insight: The different scheduling behaviors between line and biunion
    // nodes demonstrate how internal queue handling affects the dataflow behavior
    // even when the logical cycle rules are identical.
    assert_eq!(out, vec![6, 7, 6, 6, 6, 6]);
}

/// What stops a signal in the cycles above, on an edge that we can look at.
#[test]
fn a_pushed_signal_passes_only_right_behind_data() {
    type Types =
        LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, IncrementLine>;
    let mut line = work::Line::<Types>::of(IncrementLine::new());
    let output = Receiver::<Message<usize>>::new();
    let mut writer = line.writer().unwrap();
    line.pushes(&output).unwrap();

    for message in [
        Message::Flush("no data yet".into()),
        Message::Data(1),
        Message::Flush("behind data".into()),
        Message::Flush("behind a signal".into()),
    ] {
        writer.push(message).unwrap();
        line.work().unwrap();
    }
    assert_eq!(output.poll().unwrap(), Some(Message::Data(2)));
    let flush = Message::Flush("behind data".into());
    assert_eq!(output.poll().unwrap(), Some(flush));
    assert_eq!(output.poll().unwrap(), None);
}
