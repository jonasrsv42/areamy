//! What a pull line promises. It keeps the same contract as a [work](super::work) line, one pull at
//! a time.

use super::work::{Call, Kind, Repeat};
use crate::error::Error;
use crate::message::Message;
use crate::pull::{Pullable, WriterBuffer};
use crate::thread::{DefaultThread, Threaded};
use crate::{Closeable, Pushable, Writes, closed, fatal};

#[test]
fn a_routines_error_ends_the_pull() {
    let fails: [fn() -> Error; 2] = [|| fatal!("routine broke"), || closed!()];
    for at in [Call::Send, Call::Flush, Call::Next(0)] {
        for fail in fails {
            let buffer = WriterBuffer::<_, DefaultThread>::new();
            let mut writer = buffer.writer().unwrap();
            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Flush("f".into())).unwrap();
            // Closed, so that a line which misses the error ends instead of waiting.
            writer.close().unwrap();
            let mut line = buffer.then(Repeat::failing(Kind::Line, at, fail));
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
    let mut line = Breaking(Some(Message::Data(1))).then(Repeat::twice(Kind::Line));
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    let error = line.pull().unwrap_err();
    assert!(error.to_string().contains("parent broke"), "{error}");
}
