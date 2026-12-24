//! Callbacks that borrow: an exiting thread writes into, and closes, a graph of borrowed messages.
//!
//! In each test the node left running has a second producer that only the callback closes, so a
//! callback that never does runs into the deadline.

use super::mock::{SplitKey, Trim};
use crate::edge::sync::Receiver;
use crate::error::Error;
use crate::fatal;
use crate::poll;
use crate::poll::future::{Input, input, line as poll_line, output};
use crate::tests::support::{DEADLINE, deadline};
use crate::thread::{Done, Failure, Join, ThreadBundle};
use crate::work;
use crate::{At, Closeable, Message, Pushable, Pushes, Reads, Streams, Writes, bifurcation};
use std::sync::Mutex;

crate::thread_id!(FailingThread, PollThread);

/// Trims each `&str`, and fails on a blank one.
async fn trim_words<'a>(
    input: input::Receiver<&'a str>,
    output: output::Sender<&'a str>,
) -> Result<(), Error> {
    while let Input::Data(message) = input.recv().await? {
        match message.trim() {
            "" => return Err(fatal!("a blank word")),
            word => output.send(word).await?,
        }
    }
    Ok(())
}

/// A failed stream's callback owns a writer of borrowed messages: a last word, then the close.
#[test]
fn a_streams_on_done_closes_a_borrowed_writer() {
    let _deadline = deadline(DEADLINE);
    let text = String::from("path = home");
    let note = String::from(" failed ");

    let last = work::Line::of(Trim::default());
    let mut to_last = last.writer().unwrap();
    let mut router = work::Bifurcation::of(SplitKey::default());
    let mut writer = router.writer().unwrap();
    router.at_mut::<bifurcation::Left>().pushes(&last).unwrap();
    router.at_mut::<bifurcation::Right>().pushes(&last).unwrap();
    let mut reader = last.reader().unwrap();

    let mut stream = router.stream::<FailingThread>();
    let note = note.as_str();
    stream.on_done(move |done| {
        if matches!(done, Done::Error(_)) {
            to_last.push(Message::Data(note)).unwrap();
            to_last.close().unwrap();
        }
    });

    std::thread::scope(|s| {
        let handle = stream.start(s);
        writer.push(Message::Data(text.as_str())).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data("path"));
        assert_eq!(reader.read().unwrap(), Message::Data("home"));

        writer.push(Message::Data("no key")).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data("failed"));
        assert!(reader.read().unwrap_err().is_closed());
        assert!(matches!(handle.join(), Join::Error(_)));
    });
}

/// The same on a poll thread.
#[test]
fn a_poll_threads_on_done_closes_a_borrowed_writer() {
    let _deadline = deadline(DEADLINE);
    let text = String::from(" path ");
    let note = String::from(" failed ");

    let last = work::Line::of(Trim::default());
    let mut to_last = last.writer().unwrap();
    let mut thread = poll::Thread::<PollThread>::new();
    let mut node = thread
        .line(poll_line::FutureRoutine::factory(trim_words))
        .input()
        .output();
    let mut writer = node.writer().unwrap();
    node.pushes(&last).unwrap();
    let mut reader = last.reader().unwrap();
    thread.add(node);

    let note = note.as_str();
    thread.on_done(move |done| {
        if matches!(done, Done::Error(_)) {
            to_last.push(Message::Data(note)).unwrap();
            to_last.close().unwrap();
        }
    });

    std::thread::scope(|s| {
        let handle = thread.start(s);
        writer.push(Message::Data(text.as_str())).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data("path"));

        writer.push(Message::Data(" ")).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data("failed"));
        assert!(reader.read().unwrap_err().is_closed());
        assert!(matches!(handle.join(), Join::Error(_)));
    });
}

/// A bundle's callback borrows the writer the test still pushes with: when the stream fails, it
/// closes the poll thread's input.
#[test]
fn on_first_error_closes_a_writer_it_shares() {
    let _deadline = deadline(DEADLINE);
    let text = String::from("path=home");
    let note = String::from(" note ");

    // The bundle's threads may hold borrows of it, so it is declared before them.
    let shared;
    let mut thread = poll::Thread::<PollThread>::new();
    let mut node = thread
        .line(poll_line::FutureRoutine::factory(trim_words))
        .input()
        .output();
    shared = Mutex::new(node.writer().unwrap());
    let output = Receiver::new();
    node.pushes(&output).unwrap();

    let mut router = work::Bifurcation::of(SplitKey::default());
    let mut writer = router.writer().unwrap();
    router.at_mut::<bifurcation::Left>().pushes(&node).unwrap();
    router.at_mut::<bifurcation::Right>().pushes(&node).unwrap();
    thread.add(node);

    let mut bundle = ThreadBundle::new();
    bundle.add(router.stream::<FailingThread>()).add(thread);
    bundle.on_first_error(|failure| {
        assert!(matches!(failure, Failure::Error(_)));
        shared.lock().unwrap().close().unwrap();
    });

    std::thread::scope(|s| {
        let handle = bundle.start(s);
        let push = |word| shared.lock().unwrap().push(Message::Data(word));
        push(note.as_str()).unwrap();
        assert_eq!(output.read_front().unwrap(), Message::Data("note"));
        writer.push(Message::Data(text.as_str())).unwrap();
        assert_eq!(output.read_front().unwrap(), Message::Data("path"));
        assert_eq!(output.read_front().unwrap(), Message::Data("home"));

        writer.push(Message::Data("no key")).unwrap();
        assert!(output.read_front().unwrap_err().is_closed());
        assert!(push("late").unwrap_err().is_closed());
        assert!(matches!(handle.join()[..], [Join::Error(_), Join::Ok]));
    });
}
