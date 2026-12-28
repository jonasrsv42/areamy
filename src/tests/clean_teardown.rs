//! When a thread ends, the threads connected to it should end too instead of waiting forever.

use crate::error::{Error, ErrorKind};
use crate::node::line::poll::routine::tests::MockLine;
use crate::poll::thread::Thread;
use crate::sync::Receiver;
use crate::tests::support::ends;
use crate::thread::Join;
use crate::work;
use crate::{
    At, BifurcationRoutine, Flush, LineIo, LineRoutine, Next, Pushes, Reads, Streams, ThreadBundle,
    Writes, bifurcation, fatal,
};
use crate::{Closeable, Message, Pushable};
use alloc::collections::VecDeque;

crate::thread_id!(MiddleThread, PollThread);
crate::thread_id!(ProducerThread, Consumer1, Consumer2);

struct FailingMiddle;

impl crate::Send<usize> for FailingMiddle {
    fn send(&mut self, _message: usize) -> Result<(), Error> {
        Ok(())
    }
}

impl Next<usize> for FailingMiddle {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        // Line work loop calls next() before reading input, so erroring
        // here kills the thread on its first poll — no data needed.
        Err(fatal!("intentional middle-node failure"))
    }
}

impl Flush for FailingMiddle {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl LineRoutine<usize, usize> for FailingMiddle {}

struct PassThrough {
    out: VecDeque<usize>,
}

impl PassThrough {
    fn new() -> Self {
        Self {
            out: VecDeque::new(),
        }
    }
}

impl crate::Send<usize> for PassThrough {
    fn send(&mut self, m: usize) -> Result<(), Error> {
        self.out.push_back(m);
        Ok(())
    }
}

impl Next<usize> for PassThrough {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.out.pop_front())
    }
}

impl Flush for PassThrough {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl LineRoutine<usize, usize> for PassThrough {}

#[test]
fn middle_thread_error_does_not_deadlock_drain() {
    ends(|| {
        let mut middle = work::Line::of(FailingMiddle);
        let sink_node = work::Line::of(PassThrough::new());

        let writer = middle.writer().unwrap();
        middle.pushes(&sink_node).unwrap();

        let middle_thread = middle.stream::<MiddleThread>();

        let mut bundle = ThreadBundle::new();
        bundle.add(middle_thread);

        let reader = sink_node.reader().unwrap();
        let mut io = LineIo::new(writer, reader);

        std::thread::scope(|s| {
            let bundle_handle = bundle.start(s);

            // Drain in a scoped helper thread so the main thread can join the bundle.
            let drain_handle = s.spawn(move || {
                loop {
                    match io.read() {
                        Ok(_) => continue,
                        Err(e) if matches!(e.kind, ErrorKind::Closed) => break Ok::<(), Error>(()),
                        Err(other) => break Err(other),
                    }
                }
            });

            let joins = bundle_handle.join();
            let drain_result = drain_handle.join().expect("drain helper panicked");

            // Middle errored, so we expect Join::Error there; the
            // property under test is that the bundle returned at all.
            assert_eq!(joins.len(), 1);
            assert!(
                matches!(&joins[0], Join::Error(_)),
                "expected Join::Error for the failing middle thread, got {:?}",
                joins[0]
            );
            assert!(
                drain_result.is_ok(),
                "drain failed: {:?}",
                drain_result.err()
            );
        });
    })
}

/// Cross-thread sync → poll teardown.
///
/// A poll thread holds one node with a `Sync` input edge. The
/// producer side (held on the main thread as a `Box<dyn Sink>`)
/// is dropped *without* calling `close()`, simulating a sync
/// producer that dies mid-graph.
///
/// The dropped sender's refcounted close-on-drop fires the poll
/// node's `Waker`; the poll node's input phase observes `Closed` and
/// the poll thread terminates cleanly. Without close-on-drop on the
/// sync→poll bridge the poll thread's `consumer.next()` would block
/// forever.
#[test]
fn poll_thread_does_not_deadlock_when_sync_input_drops() {
    ends(|| {
        let mut thread = Thread::<PollThread>::new();
        let node = thread.line(MockLine::new).input().output();

        let input = node.writer().unwrap();

        thread.add(node);
        std::thread::scope(|s| {
            let handle = thread.start(s);

            // Producer dies without calling close().
            drop(input);

            let join = handle.join();
            assert!(
                matches!(join, Join::Ok),
                "expected Join::Ok, got {:?}",
                join
            );
        });
    })
}

// ---- shared routines for the topology tests below ----

/// Bifurcation tee: each input value is duplicated to both outputs.
/// Lets us prove that a single producer thread can fan data out to
/// two sibling consumer threads through bifurcation.
struct Tee {
    left: VecDeque<usize>,
    right: VecDeque<usize>,
}
impl Tee {
    fn new() -> Self {
        Self {
            left: VecDeque::new(),
            right: VecDeque::new(),
        }
    }
}
impl crate::Send<usize> for Tee {
    fn send(&mut self, m: usize) -> Result<(), Error> {
        self.left.push_back(m);
        self.right.push_back(m);
        Ok(())
    }
}
impl Next<usize, bifurcation::Left> for Tee {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.left.pop_front())
    }
}
impl Next<usize, bifurcation::Right> for Tee {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.right.pop_front())
    }
}
impl Flush for Tee {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}
impl BifurcationRoutine<usize, usize, usize> for Tee {}

/// Fan-out: one producer thread runs a bifurcation that duplicates
/// each value to two consumer threads, each pushing to its own sync
/// receiver on the main thread. Closing the writer cascades through
/// the bifurcation and both consumer threads exit cleanly.
#[test]
fn fan_out_bifurcation_into_two_consumer_threads() {
    ends(|| {
        let mut tee = work::Bifurcation::of(Tee::new());
        let mut consumer_a = work::Line::of(PassThrough::new());
        let mut consumer_b = work::Line::of(PassThrough::new());

        let mut writer = tee.writer().unwrap();

        tee.at_mut(bifurcation::Left).pushes(&consumer_a).unwrap();
        tee.at_mut(bifurcation::Right).pushes(&consumer_b).unwrap();

        let output_a: Receiver<Message<usize>> = Receiver::new();
        let output_b: Receiver<Message<usize>> = Receiver::new();
        consumer_a.pushes(&output_a).unwrap();
        consumer_b.pushes(&output_b).unwrap();

        let producer_thread = tee.stream::<ProducerThread>();
        let consumer_a_thread = consumer_a.stream::<Consumer1>();
        let consumer_b_thread = consumer_b.stream::<Consumer2>();

        let mut bundle = ThreadBundle::new();
        bundle
            .add(producer_thread)
            .add(consumer_a_thread)
            .add(consumer_b_thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            for v in 0..4 {
                writer.push(Message::Data(v)).unwrap();
            }
            writer.close().unwrap();

            let drain = |rx: Receiver<Message<usize>>| -> Vec<usize> {
                let mut got = Vec::new();
                loop {
                    match rx.read_front() {
                        Ok(Message::Data(v)) => got.push(v),
                        Ok(_) => continue,
                        Err(e) if matches!(e.kind, ErrorKind::Closed) => break,
                        Err(other) => panic!("unexpected drain error: {:?}", other),
                    }
                }
                got
            };
            let a = drain(output_a);
            let b = drain(output_b);
            let joins = handle.join();

            assert_eq!(a, vec![0, 1, 2, 3]);
            assert_eq!(b, vec![0, 1, 2, 3]);
            assert_eq!(joins.len(), 3);
            for j in joins.iter() {
                assert!(matches!(j, Join::Ok), "expected Join::Ok, got {:?}", j);
            }
        });
    })
}
