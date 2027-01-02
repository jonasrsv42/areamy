//! Data that is not [`Clone`] through the connections with a single consumer.
//!
//! The output of a work node can go to several consumers, so it has to be `Clone`, also behind
//! `via`. Its input doesn't.

use crate::error::Error;
use crate::node::line::LineRoutine;
use crate::poll::future::{Input, input, output};
use crate::pull::{self, Reader, WriterBuffer};
use crate::tests::support::{DEADLINE, deadline};
use crate::work::{self, Writer};
use crate::{
    DefaultThread, Message, Next, Origin, Pullable, Pushable, Reads, Send, Tees, Via, Writes, poll,
};
use alloc::collections::VecDeque;

#[derive(Debug, PartialEq)]
struct Owned(usize);

#[derive(Debug, PartialEq, Eq)]
struct OwnedSignal;

impl Origin for OwnedSignal {}

#[derive(Default)]
struct Increment {
    output: VecDeque<usize>,
}

impl Send<Owned> for Increment {
    fn send(&mut self, message: Owned) -> Result<(), Error> {
        self.output.push_back(message.0 + 1);
        Ok(())
    }
}

impl Next<Owned> for Increment {
    fn next(&mut self) -> Result<Option<Owned>, Error> {
        Ok(self.output.pop_front().map(Owned))
    }
}

impl Next<usize> for Increment {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop_front())
    }
}

impl crate::Flush for Increment {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl LineRoutine<Owned, Owned> for Increment {}
impl LineRoutine<Owned, usize> for Increment {}

/// Here the signal isn't `Clone` either.
#[test]
fn pull_chain_moves_data_and_signals() {
    let buffer = WriterBuffer::new();
    let mut writer = Writer::of(&buffer).unwrap();
    let chain = buffer
        .via(pull::Line::of(Increment::default()))
        .unwrap()
        .via::<Owned>(pull::Line::of(Increment::default()))
        .unwrap();
    let mut reader = Reader::new(chain);

    writer.push(Message::Data(Owned(1))).unwrap();
    writer.push(Message::Flush(OwnedSignal)).unwrap();
    drop(writer);

    // There is no buffer to look in, and it doesn't pull.
    assert_eq!(crate::Reader::poll(&mut reader).unwrap(), None);
    assert_eq!(reader.pull().unwrap(), Message::Data(Owned(3)));
    assert_eq!(reader.pull().unwrap(), Message::Flush(OwnedSignal));
    assert!(reader.pull().unwrap_err().is_closed());
}

#[test]
fn work_line_moves_its_input() {
    let line = work::Line::of(Increment::default());
    let mut writer = line.writer().unwrap();
    let mut reader = line.reader::<usize>().unwrap();

    writer.push(Message::Data(Owned(1))).unwrap();

    assert_eq!(reader.read().unwrap(), Message::Data(2));
}

#[test]
fn poll_via_moves_data() {
    let _deadline = deadline(DEADLINE);
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread
        .line(
            |input: input::Receiver<Owned>, output: output::Sender<Owned>| async move {
                while let Input::Data(data) = input.recv().await? {
                    output.send(data).await?;
                }
                Ok(())
            },
        )
        .input();
    let mut writer = head.writer().unwrap();
    let tail = thread.line(
        |input: input::Receiver<Owned>, output: output::Sender<usize>| async move {
            while let Input::Data(Owned(value)) = input.recv().await? {
                output.send(value).await?;
            }
            Ok(())
        },
    );
    let mut tail = head.via(tail).unwrap().output();
    let mut reader = tail.tee().unwrap();
    thread.add(tail);

    std::thread::scope(move |s| {
        thread.start(s);
        writer.push(Message::Data(Owned(1))).unwrap();
        assert_eq!(reader.read().unwrap(), Message::Data(1));
    });
}
