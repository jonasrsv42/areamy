//! Borrowed routines on the `Pollable` (async) connection trait.

use super::mock::{
    BorrowingLine, BorrowingSink, LifetimePollThread, PollBorrowingBiunion, PollBorrowingLine,
    box_borrowing_sink,
};
use crate::biunion::Inputs;
use crate::edge::sync::Receiver;
use crate::graph::{Add, Get};
use crate::poll;
use crate::tests::mock::WakingOutput;
use crate::tests::support::ends;
use crate::thread::ThreadBundle;
use crate::wake::LocalWaker;
use crate::work;
use crate::{At, Closeable, Message, Pushable, Pushes, Streams, Via, Writes, biunion};

#[test]
fn line_poll_borrowed() {
    ends(|| {
        let multiplier: usize = 5;
        let mut thread = poll::Thread::<LifetimePollThread>::new();

        let multiplier_ref = &multiplier;
        let mut node = thread
            .line(move |w: poll::Wakers| PollBorrowingLine {
                multiplier: multiplier_ref,
                output: WakingOutput::new(w.output),
            })
            .input()
            .output();

        let mut input = node.writer().unwrap();
        let output = Receiver::new();
        node.pushes(&output).unwrap();

        thread.add(node);

        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            input.push(Message::Data(2)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(10));

            input.push(Message::Data(3)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(15));

            input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = multiplier;
    })
}

#[test]
fn biunion_poll_borrowed() {
    ends(|| {
        let bias: usize = 7;
        let mut thread = poll::Thread::<LifetimePollThread>::new();

        let bias_ref = &bias;
        let mut node = thread
            .biunion(
                move |w: poll::Wakers<Inputs<LocalWaker>>| PollBorrowingBiunion {
                    bias: bias_ref,
                    output: WakingOutput::new(w.output),
                },
            )
            .at(biunion::Left)
            .input()
            .at(biunion::Right)
            .input()
            .output();

        let mut left = node.at_ref(biunion::Left).writer().unwrap();
        let mut right = node.at_ref(biunion::Right).writer().unwrap();
        let output = Receiver::new();
        node.pushes(&output).unwrap();

        thread.add(node);

        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            left.push(Message::Data(3)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(10)); // 3 + 7

            right.push(Message::Data(2)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(14)); // 2 * 7

            left.close().unwrap();
            right.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = bias;
    })
}

/// Two poll line nodes wired with `via` — node `b` consumes `a` as
/// an `Upstream<'params>` (in-thread, no Mutex). Both routines borrow
/// `&multiplier`.
#[test]
fn poll_async_parent_chain_borrowed() {
    ends(|| {
        let multiplier: usize = 4;
        let mut thread = poll::Thread::<LifetimePollThread>::new();

        let multiplier_ref = &multiplier;

        let a = thread
            .line(move |w: poll::Wakers| PollBorrowingLine {
                multiplier: multiplier_ref,
                output: WakingOutput::new(w.output),
            })
            .input();

        let mut input = a.writer().unwrap();

        let mut b = a
            .via(thread.line(move |w: poll::Wakers| PollBorrowingLine {
                multiplier: multiplier_ref,
                output: WakingOutput::new(w.output),
            }))
            .unwrap()
            .output();

        let output = Receiver::new();
        b.pushes(&output).unwrap();

        thread.add(b);

        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            // 1 → ×4 (a) → 4 → ×4 (b) → 16
            input.push(Message::Data(1)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(16));

            input.push(Message::Data(3)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(48));

            input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = multiplier;
    })
}

/// Add a `Box<dyn Sink + 'params>` directly onto a Sync poll line
/// node's output `Fanout`. The sink holds `&config`; without `'params` on
/// `OutputKind::Output` and the matching `Add` impl this would not compile.
#[test]
fn poll_borrowed_output_sink() {
    ends(|| {
        let multiplier: usize = 2;
        let config: usize = 99;
        let mut thread = poll::Thread::<LifetimePollThread>::new();

        let multiplier_ref = &multiplier;
        let mut node = thread
            .line(move |w: poll::Wakers| PollBorrowingLine {
                multiplier: multiplier_ref,
                output: WakingOutput::new(w.output),
            })
            .input()
            .output();

        let mut input = node.writer().unwrap();
        let output = Receiver::new();
        let forward = Get::get(&output).unwrap();
        let sink = BorrowingSink {
            _config: &config,
            forward,
        };
        Add::add(&mut node, box_borrowing_sink(sink)).unwrap();

        thread.add(node);

        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            input.push(Message::Data(6)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(12));

            input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = (multiplier, config);
    })
}

/// `borrowed_parent_node.pushes(&poll_node)` — exercises the poll
/// node's `Get<dyn Sink + 'params>` impl from the *child* side. If
/// the impl is `'static`-defaulted, `'params` collapses and the borrowed
/// parent fails to compile.
#[test]
fn poll_node_input_from_borrowed_parent() {
    ends(|| {
        let mult: usize = 2;
        let mut work_line = work::Line::of(BorrowingLine::new(&mult));

        let mut poll_thread = poll::Thread::<LifetimePollThread>::new();
        let mult_ref = &mult;
        let mut poll_node = poll_thread
            .line(move |w: poll::Wakers| PollBorrowingLine {
                multiplier: mult_ref,
                output: WakingOutput::new(w.output),
            })
            .input()
            .output();

        let mut input = work_line.writer().unwrap();
        work_line.pushes(&poll_node).unwrap();

        let output = Receiver::new();
        poll_node.pushes(&output).unwrap();

        poll_thread.add(poll_node);
        let work_thread = work_line.stream::<LifetimePollThread>();

        let mut bundle = ThreadBundle::new();
        bundle.add(work_thread);
        bundle.add(poll_thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            // 3 → work_line ×2 → 6 → poll_node ×2 → 12
            input.push(Message::Data(3)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(12));

            input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = mult;
    })
}
