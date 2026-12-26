//! A graph with a cycle: the biunion adds 1, and the bifurcation sends it back until it is above 5.
//!
//! The way back uses `pushes`, which only lets a signal pass right behind data. Otherwise a signal
//! would travel around the loop forever.

use crate::error::Error;
use crate::node::{bifurcation, biunion};
use crate::tests::support::{DEADLINE, deadline};
use crate::work;
use crate::{At, BifurcationRoutine, BiunionRoutine, LineIo, Message, Pushes, Reads, Via, Writes};
use alloc::collections::VecDeque;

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
    assert_eq!(io.flush("hello").unwrap(), vec![6]);
}

#[test]
fn test_cycle_with_multiple_values() {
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

    // Biunion prioritizes the left (feedback) input, so values 1-5 each
    // fully cycle (becoming 6) before value 6 is processed (becoming 7).
    assert_eq!(io.flush("flush-test").unwrap(), vec![6, 6, 6, 6, 6, 7]);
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
    let _deadline = deadline(DEADLINE);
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

    // A line has a single input queue, so a value that comes back waits behind the ones already in
    // it. In the first lap only 5 and 6 get above 5, and they leave as 6 and 7. The rest need more
    // laps.
    assert_eq!(io.flush("line-cycle-test").unwrap(), vec![6, 7, 6, 6, 6, 6]);
}
