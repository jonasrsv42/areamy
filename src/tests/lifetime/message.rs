//! Messages that borrow: nodes carry slices of a text on the test's stack, each in a [Cell], so
//! the data is `Send` but not `Sync`.
//!
//! The data and the signal borrow here; the other modules mostly borrow in the routine.

use super::mock::{Cue, Merge, SplitKey, Trim, Word};
use crate::biunion::Inputs;
use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::poll;
use crate::poll::future::{Input, input, output};
use crate::pull;
use crate::tests::support::ends;
use crate::thread::{Join, ThreadBundle};
use crate::work;
use crate::writer::pull::WriterBuffer;
use crate::{
    At, BifurcationIo, BiunionIo, Closeable, Expects, LineIo, Message, Pushable, Pushes, Reads,
    Schedules, Streams, Tees, Via, bifurcation, biunion,
};
use core::cell::Cell;

crate::thread_id!(RouteThread, MergeThread, PollThread);

/// `via` into and out of every work node, each side of the two-sided ones included. The signal
/// borrows too.
#[test]
fn owning_chain_carries_borrowed_messages() {
    ends(|| {
        let text = String::from(" path = home = work ");
        let note = String::from(" note ");
        let cue = String::from("end");

        let buffer = WriterBuffer::new();
        let mut to_path = work::Writer::of(&buffer).unwrap();
        let pulled = work::Pulled::of(buffer.via(pull::Line::of(Trim::default())).unwrap());
        let mut outer = pulled
            .via(work::Bifurcation::of(SplitKey::default()))
            .unwrap();
        let mut key = outer.at_mut(bifurcation::Left).tee().unwrap();
        let mut inner = outer
            .at(bifurcation::Right)
            .via(work::Bifurcation::of(SplitKey::default()))
            .unwrap();
        let mut last = inner.at_mut(bifurcation::Right).tee().unwrap();

        let head = work::Line::of(Trim::default());
        let mut to_note = work::Writer::of(&head).unwrap();
        let tail = head.via(work::Line::of(Trim::default())).unwrap();

        let merge = work::Biunion::of(Merge::default());
        let merge = inner
            .at(bifurcation::Left)
            .via(merge.at(biunion::Left))
            .unwrap();
        let merge = tail.via(merge.at(biunion::Right)).unwrap();
        let mut reader = merge.reader().unwrap();

        to_path
            .push(Message::Data(Cell::new(text.as_str())))
            .unwrap();
        to_note
            .push(Message::Data(Cell::new(note.as_str())))
            .unwrap();
        to_path.push(Message::Flush(Cue(&cue))).unwrap();
        to_path.close().unwrap();
        to_note.close().unwrap();

        assert_eq!(reader.read().unwrap(), Message::Data(Cell::new("home")));
        assert_eq!(reader.read().unwrap(), Message::Data(Cell::new("note")));
        assert_eq!(reader.read().unwrap(), Message::Flush(Cue("end")));
        assert_eq!(key.read().unwrap(), Message::Data(Cell::new("path")));
        assert_eq!(last.read().unwrap(), Message::Data(Cell::new("work")));
    })
}

/// `pushes` from and into each side, between threads.
#[test]
fn pushes_carry_borrowed_messages_between_threads() {
    ends(|| {
        let text = String::from("path=home");
        let cue = String::from("end");

        let mut feed = work::Line::of(Trim::default());
        let mut writer = work::Writer::of(&feed).unwrap();
        let mut router = work::Bifurcation::of(SplitKey::default());
        router.expects::<Word>();
        feed.pushes(&router).unwrap();
        router.schedules(feed).unwrap();

        let mut merge = work::Biunion::of(Merge::default());
        router
            .at_mut(bifurcation::Left)
            .pushes(&merge.at_ref(biunion::Left))
            .unwrap();
        router
            .at_mut(bifurcation::Right)
            .pushes(&merge.at_ref(biunion::Right))
            .unwrap();
        let output = Receiver::new();
        merge.pushes(&output).unwrap();

        let mut bundle = ThreadBundle::new();
        bundle.add(router.stream::<RouteThread>());
        bundle.add(merge.stream::<MergeThread>());

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            writer
                .push(Message::Data(Cell::new(text.as_str())))
                .unwrap();
            writer.push(Message::Flush(Cue(&cue))).unwrap();
            writer.close().unwrap();

            // The sides race into the merge, so only the set of messages is fixed.
            let mut words = Vec::new();
            while let Ok(message) = output.read_front() {
                match message {
                    Message::Data(word) => words.push(word.get()),
                    signal => assert_eq!(signal, Message::Flush(Cue("end"))),
                }
            }
            words.sort_unstable();
            assert_eq!(words, ["home", "path"]);
            assert!(handle.join().errors().is_empty());
        });
    })
}

/// The `Io` pairs collect the borrowed data a borrowed signal chases out of each node kind.
#[test]
fn io_collects_borrowed_messages() {
    ends(|| {
        let text = String::from(" path=home ");
        let cue = String::from("end");

        let line = work::Line::of(Trim::default());
        let mut io = LineIo::new(work::Writer::of(&line).unwrap(), line.reader().unwrap());
        io.push(Message::Data(Cell::new(text.as_str()))).unwrap();
        assert_eq!(io.flush(Cue(&cue)).unwrap(), [Cell::new("path=home")]);

        let mut router = work::Bifurcation::of(SplitKey::default());
        let writer = work::Writer::of(&router).unwrap();
        let left = router.at_mut(bifurcation::Left).tee().unwrap();
        let right = router.at_mut(bifurcation::Right).tee().unwrap();
        let mut io = BifurcationIo::new(writer, left, right, router);
        io.push(Message::Data(Cell::new(text.trim()))).unwrap();
        assert_eq!(io.left_mark(Cue(&cue)).unwrap(), [Cell::new("path")]);

        let merge = work::Biunion::of(Merge::default());
        let left = work::Writer::of(&merge.at_ref(biunion::Left)).unwrap();
        let right = work::Writer::of(&merge.at_ref(biunion::Right)).unwrap();
        let mut io = BiunionIo::new(left, right, merge.reader().unwrap());
        io.left_push(Message::Data(Cell::new(text.trim()))).unwrap();
        assert_eq!(io.left_mark(Cue(&cue)).unwrap(), [Cell::new("path=home")]);
    })
}

/// Trims each [Word] a poll line gets.
async fn trim<'a>(
    input: input::Receiver<Word<'a>>,
    output: output::Sender<Word<'a>>,
) -> Result<(), Error> {
    while let Input::Data(message) = input.recv().await? {
        output.send(Cell::new(message.get().trim())).await?;
    }
    Ok(())
}

/// Joins a poll biunion's sides: a word from the left, then one from the right.
async fn alternate<'a>(
    Inputs { left, right }: Inputs<input::Receiver<Word<'a>>>,
    output: output::Sender<Word<'a>>,
) -> Result<(), Error> {
    while let (Input::Data(first), Input::Data(second)) = (left.recv().await?, right.recv().await?)
    {
        output.send(first).await?;
        output.send(second).await?;
    }
    Ok(())
}

/// Every poll edge: `.input()` and `via` into a line and into a biunion's sides, `.output()`.
#[test]
fn poll_nodes_carry_borrowed_messages() {
    ends(|| {
        let text = String::from(" path ");
        let note = String::from("home");
        let cue = String::from("end");

        let mut thread = poll::Thread::<PollThread>::new();
        let head = thread.line(trim).input();
        let mut left = work::Writer::of(&head).unwrap();
        let tail = head.via(thread.line(trim)).unwrap();
        let merge = thread.biunion(alternate).at(biunion::Right).input();
        let mut right = work::Writer::of(&merge.at_ref(biunion::Right)).unwrap();
        let mut merge = tail.via(merge.at(biunion::Left)).unwrap().output();
        let mut seen = merge.tee().unwrap();
        let output = Receiver::new();
        merge.pushes(&output).unwrap();
        thread.add(merge);

        std::thread::scope(|s| {
            let handle = thread.start(s);

            left.push(Message::Data(Cell::new(text.as_str()))).unwrap();
            right.push(Message::Data(Cell::new(note.as_str()))).unwrap();
            for word in ["path", "home"] {
                assert_eq!(output.read_front().unwrap(), Message::Data(Cell::new(word)));
                assert_eq!(seen.read().unwrap(), Message::Data(Cell::new(word)));
            }
            left.push(Message::Flush(Cue(&cue))).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Flush(Cue("end")));

            left.close().unwrap();
            right.close().unwrap();
            assert!(matches!(handle.join(), Join::Ok));
        });
    })
}

/// work → poll → work: `pushes` into and out of a poll line on one path, a `.sink` out of one on
/// the other.
#[test]
fn borrowed_messages_bridge_work_and_poll() {
    ends(|| {
        let text = String::from("path = home");
        let cue = String::from("end");

        let mut router = work::Bifurcation::of(SplitKey::default());
        let mut writer = work::Writer::of(&router).unwrap();

        let mut thread = poll::Thread::<PollThread>::new();
        let mut bridge = thread.line(trim).input().output();
        let values = Receiver::new();
        let direct = thread.line(trim).input().sink(values.sender());
        router.at_mut(bifurcation::Left).pushes(&bridge).unwrap();
        router.at_mut(bifurcation::Right).pushes(&direct).unwrap();

        let mut tail = work::Line::of(Trim::default());
        bridge.pushes(&tail).unwrap();
        let keys = Receiver::new();
        tail.pushes(&keys).unwrap();
        thread.add(bridge);
        thread.add(direct);

        let mut bundle = ThreadBundle::new();
        bundle.add(router.stream::<RouteThread>());
        bundle.add(tail.stream::<MergeThread>());
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            writer
                .push(Message::Data(Cell::new(text.as_str())))
                .unwrap();
            writer.push(Message::Flush(Cue(&cue))).unwrap();
            for (output, word) in [(&keys, "path"), (&values, "home")] {
                assert_eq!(output.read_front().unwrap(), Message::Data(Cell::new(word)));
                assert_eq!(output.read_front().unwrap(), Message::Flush(Cue("end")));
            }

            writer.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });
    })
}
