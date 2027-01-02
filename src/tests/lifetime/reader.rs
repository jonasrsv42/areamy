//! Readers of nodes that borrow.

use super::mock::BorrowingLine;
use crate::pull;
use crate::tests::support::ends;
use crate::work;
use crate::writer::pull::WriterBuffer;
use crate::{DefaultThread, LineIo, Message, Pullable, Pushable, Reads, Tees, Via, Writes};

/// [`work::Reader`] owning a borrowed work-line. Drives the line on
/// the main thread (no `ThreadBundle` — `Reader::read` is synchronous).
#[test]
fn work_reader_owns_borrowed_line() {
    ends(|| {
        let multiplier: usize = 3;
        let line = work::Line::of(BorrowingLine::new(&multiplier));

        let writer = line.writer().unwrap();
        let reader = line.reader().unwrap();
        let mut io = LineIo::new(writer, reader);

        io.push(Message::Data(4)).unwrap();
        assert_eq!(io.read().unwrap(), Message::Data(12));

        let _ = multiplier;
    })
}

/// [`work::tee::Reader`] attached to a borrowed work-line as an output Receiver.
#[test]
fn tee_reader_attached_to_borrowed_line() {
    ends(|| {
        let multiplier: usize = 5;
        let mut line = work::Line::of(BorrowingLine::new(&multiplier));

        let mut tee_reader = line.tee().unwrap();
        let writer = line.writer().unwrap();

        let mut reader = LineIo::new(writer, line.reader().unwrap());
        reader.push(Message::Data(2)).unwrap();

        // Reader drives line.work(); both the work::Reader buffer and the tee
        // Receiver see the same output.
        assert_eq!(reader.read().unwrap(), Message::Data(10));
        assert_eq!(tee_reader.read().unwrap(), Message::Data(10));

        let _ = multiplier;
    })
}

/// [`pull::Reader`] wrapping a borrowed pull-line.
#[test]
fn pull_reader_wraps_borrowed_pull_line() {
    ends(|| {
        let multiplier: usize = 4;
        let buffer = WriterBuffer::new();
        let mut writer = buffer.writer().unwrap();

        let pull_line = buffer
            .via(pull::Line::of(BorrowingLine::new(&multiplier)))
            .unwrap();
        let mut reader = pull::Reader::new(pull_line);

        writer.push(Message::Data(2)).unwrap();
        assert_eq!(reader.pull().unwrap(), Message::Data(8));

        let _ = multiplier;
    })
}

/// Messages that borrow: through a [`WriterBuffer`], a tee and a reader.
#[test]
fn readers_carry_borrowed_messages() {
    ends(|| {
        let word = String::from("hello");
        let buffer = WriterBuffer::<Message<&str>, DefaultThread>::new();
        let mut writer = work::Writer::of(&buffer).unwrap();

        let mut pulled = work::Pulled::of(buffer);
        let mut tee_reader = pulled.tee().unwrap();
        let mut reader = pulled.reader().unwrap();

        writer.push(Message::Data(word.as_str())).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data("hello"));
        assert_eq!(tee_reader.read().unwrap(), Message::Data("hello"));
    })
}
