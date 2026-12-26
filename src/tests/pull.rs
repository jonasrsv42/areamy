//! What a pull line promises. It keeps the same contract as a [work](super::work) line, one pull at
//! a time.

use super::work::{Call, FLUSHED, Failing, Kind, Twice, is_closed};
use crate::error::Error;
use crate::message::Message;
use crate::pull::{Pullable, WriterBuffer};
use crate::thread::{DefaultThread, Threaded};
use crate::work::Writer;
use crate::{Closeable, Pushable, Writes, closed, fatal};

type Buffer = WriterBuffer<Message<usize>, DefaultThread>;

/// A buffer that has `messages` and is closed, so that a pull past them fails instead of waiting.
fn closed_after(messages: &[Message<usize>]) -> Buffer {
    let buffer = Buffer::new();
    let mut writer: Writer<Message<usize>> = buffer.writer().unwrap();
    for message in messages {
        writer.push(message.clone()).unwrap();
    }
    writer.close().unwrap();
    buffer
}

#[test]
fn each_pull_gives_the_next_message_in_order() {
    let marker = Message::Marker("m".into());
    let flush = Message::Flush("f".into());
    let buffer = closed_after(&[
        Message::Data(1),
        Message::Data(2),
        marker.clone(),
        flush.clone(),
        Message::Data(3),
    ]);
    let mut line = buffer.then(Twice::new(Kind::Line));

    let mut expected: Vec<Message<usize>> = [1, 1, 2, 2].map(Message::Data).into();
    expected.push(marker);
    expected.extend([FLUSHED, FLUSHED].map(Message::Data));
    expected.push(flush);
    expected.extend([3, 3].map(Message::Data));
    for message in expected {
        assert_eq!(line.pull().unwrap(), message);
    }
    assert!(is_closed(line.pull()));
}

#[test]
fn a_routines_error_ends_the_pull() {
    let fails: [fn() -> Error; 2] = [|| fatal!("routine broke"), || closed!()];
    for at in [Call::Send, Call::Flush, Call::Next(0)] {
        for fail in fails {
            let buffer = closed_after(&[Message::Data(1), Message::Flush("f".into())]);
            let mut line = buffer.then(Failing { at, fail });
            let error = line.pull().unwrap_err();
            assert_eq!(error.is_closed(), fail().is_closed(), "{at:?}");
        }
    }
}

/// Gives one message and fails after that.
struct Breaking(Option<Message<usize>>);

impl Threaded for Breaking {
    type ThreadId = DefaultThread;
}

impl Pullable for Breaking {
    type Message = Message<usize>;

    fn pull(&mut self) -> Result<Message<usize>, Error> {
        self.0.take().ok_or_else(|| fatal!("parent broke"))
    }
}

#[test]
fn a_parents_error_ends_the_pull() {
    let mut line = Breaking(Some(Message::Data(1))).then(Twice::new(Kind::Line));
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    let error = line.pull().unwrap_err();
    assert!(error.to_string().contains("parent broke"), "{error}");
}
