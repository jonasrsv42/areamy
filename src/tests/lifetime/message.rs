//! Messages that borrow: nodes carry `&str` slices of a text on the test's stack.
//!
//! The data and the signal borrow here; the other modules mostly borrow in the routine.

use super::mock::{Cue, Merge, SplitKey, Trim};
use crate::edge::sync::Receiver;
use crate::tests::support::{DEADLINE, deadline};
use crate::thread::ThreadBundle;
use crate::work;
use crate::writer::pull::WriterBuffer;
use crate::{
    At, BifurcationIo, BiunionIo, Closeable, Expects, LineIo, Message, Pullable, Pushable, Pushes,
    Reads, Schedules, Streams, Tees, Via, Writes, bifurcation, biunion,
};

crate::thread_id!(RouteThread, MergeThread);

/// `via` into and out of every work node, each side of the two-sided ones included. The signal
/// borrows too.
#[test]
fn owning_chain_carries_borrowed_messages() {
    let _deadline = deadline(DEADLINE);
    let text = String::from(" path = home = work ");
    let note = String::from(" note ");
    let cue = String::from("end");

    let buffer = WriterBuffer::new();
    let mut to_path = work::Writer::of(&buffer).unwrap();
    let pulled = work::Pulled::of(buffer.then(Trim::default()));
    let mut outer = pulled
        .via(work::Bifurcation::of(SplitKey::default()))
        .unwrap();
    let mut key = outer.at_mut::<bifurcation::Left>().tee().unwrap();
    let mut inner = outer
        .at::<bifurcation::Right>()
        .via(work::Bifurcation::of(SplitKey::default()))
        .unwrap();
    let mut last = inner.at_mut::<bifurcation::Right>().tee().unwrap();

    let head = work::Line::of(Trim::default());
    let mut to_note = work::Writer::of(&head).unwrap();
    let tail = head.via(work::Line::of(Trim::default())).unwrap();

    let merge = work::Biunion::of(Merge::default());
    let merge = inner
        .at::<bifurcation::Left>()
        .via(merge.at::<biunion::Left>())
        .unwrap();
    let merge = tail.via(merge.at::<biunion::Right>()).unwrap();
    let mut reader = merge.reader().unwrap();

    to_path.push(Message::Data(text.as_str())).unwrap();
    to_note.push(Message::Data(note.as_str())).unwrap();
    to_path.push(Message::Flush(Cue(&cue))).unwrap();
    to_path.close().unwrap();
    to_note.close().unwrap();

    assert_eq!(reader.read().unwrap(), Message::Data("home"));
    assert_eq!(reader.read().unwrap(), Message::Data("note"));
    assert_eq!(reader.read().unwrap(), Message::Flush(Cue("end")));
    assert_eq!(key.read().unwrap(), Message::Data("path"));
    assert_eq!(last.read().unwrap(), Message::Data("work"));
}

/// `pushes` from and into each side, between threads.
#[test]
fn pushes_carry_borrowed_messages_between_threads() {
    let _deadline = deadline(DEADLINE);
    let text = String::from("path=home");
    let cue = String::from("end");

    let mut feed = work::Line::of(Trim::default());
    let mut writer = work::Writer::of(&feed).unwrap();
    let mut router = work::Bifurcation::of(SplitKey::default());
    router.expects::<&str>();
    feed.pushes(&router).unwrap();
    router.schedules(feed).unwrap();

    let mut merge = work::Biunion::of(Merge::default());
    router
        .at_mut::<bifurcation::Left>()
        .pushes(&merge.at_ref::<biunion::Left>())
        .unwrap();
    router
        .at_mut::<bifurcation::Right>()
        .pushes(&merge.at_ref::<biunion::Right>())
        .unwrap();
    let output = Receiver::new();
    merge.pushes(&output).unwrap();

    let mut bundle = ThreadBundle::new();
    bundle.add(router.stream::<RouteThread>());
    bundle.add(merge.stream::<MergeThread>());

    std::thread::scope(|s| {
        let handle = bundle.start(s);

        writer.push(Message::Data(text.as_str())).unwrap();
        writer.push(Message::Flush(Cue(&cue))).unwrap();
        writer.close().unwrap();

        // The sides race into the merge, so only the set of messages is fixed.
        let mut words = Vec::new();
        while let Ok(message) = output.read_front() {
            match message {
                Message::Data(word) => words.push(word),
                signal => assert_eq!(signal, Message::Flush(Cue("end"))),
            }
        }
        words.sort_unstable();
        assert_eq!(words, ["home", "path"]);
        assert!(handle.join().errors().is_empty());
    });
}

/// The `Io` pairs collect the borrowed data a signal chases out of each node kind.
#[test]
fn io_collects_borrowed_messages() {
    let _deadline = deadline(DEADLINE);
    let text = String::from(" path=home ");

    let line = work::Line::of(Trim::default());
    let mut io = LineIo::new(line.writer().unwrap(), line.reader().unwrap());
    io.push(Message::Data(text.as_str())).unwrap();
    assert_eq!(io.flush("end").unwrap(), ["path=home"]);

    let mut router = work::Bifurcation::of(SplitKey::default());
    let writer = router.writer().unwrap();
    let left = router.at_mut::<bifurcation::Left>().tee().unwrap();
    let right = router.at_mut::<bifurcation::Right>().tee().unwrap();
    let mut io = BifurcationIo::new(writer, left, right, router);
    io.push(Message::Data(text.trim())).unwrap();
    assert_eq!(io.left_mark("mark").unwrap(), ["path"]);

    let merge = work::Biunion::of(Merge::default());
    let left = merge.at_ref::<biunion::Left>().writer().unwrap();
    let right = merge.at_ref::<biunion::Right>().writer().unwrap();
    let mut io = BiunionIo::new(left, right, merge.reader().unwrap());
    io.left_push(Message::Data(text.trim())).unwrap();
    assert_eq!(io.left_mark("mark").unwrap(), ["path=home"]);
}
