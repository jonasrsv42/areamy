//! What a pull line promises. It keeps the same contract as a [work](super::work) line, one pull at
//! a time.

use super::work::{Call, Repeat};
use crate::error::Error;
use crate::graph::{At, Edge, Multiplicity, Out};
use crate::message::Message;
use crate::node::biunion;
use crate::node::line::routine::tests::MockLine;
use crate::pull::{Line, Pullable, WriterBuffer};
use crate::thread::{DefaultThread, Threaded};
use crate::{Closeable, Expects, Pushable, Reads, Via, Writes, closed, fatal, work};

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
            let mut line = buffer.via(Line::of(Repeat::failing(at, fail))).unwrap();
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

impl Edge<Out> for Breaking {
    type Message = Message<usize>;
}

impl Pullable for Breaking {
    fn pull(&mut self) -> Result<Message<usize>, Error> {
        self.0.take().ok_or_else(|| fatal!("parent broke"))
    }
}

#[test]
fn a_parents_error_ends_the_pull() {
    let mut line = Breaking(Some(Message::Data(1)))
        .via(Line::of(Repeat::default()))
        .unwrap();
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    assert_eq!(line.pull().unwrap(), Message::Data(1));
    let error = line.pull().unwrap_err();
    assert!(error.to_string().contains("parent broke"), "{error}");
}

/// Its type stays the same with every line, so we can add them in a loop.
#[test]
fn lines_are_added_to_a_boxed_chain_in_a_loop() {
    type Chain = Box<dyn Pullable<ThreadId = DefaultThread, Message = Message<usize>>>;

    let buffer = WriterBuffer::new();
    let mut writer = buffer.writer().unwrap();
    let mut chain: Chain = Box::new(buffer);
    for _ in 0..3 {
        chain = Box::new(chain.via(Line::of(MockLine::new())).unwrap());
    }

    writer.push(Message::Data(1)).unwrap();
    // 1 → 2 → 4 → 8.
    assert_eq!(chain.pull().unwrap(), Message::Data(8));
}

/// In a function that takes a [Pullable], its message has no say in what the other nodes take.
#[test]
fn a_generic_pullable_does_not_decide_the_data_of_other_nodes() {
    fn build<PullableType, SignalType>(_: PullableType) -> Result<(), Error>
    where
        PullableType: Pullable<Message = Message<Vec<i16>, SignalType>>,
        SignalType: crate::Origin + Clone + 'static,
    {
        let other = work::Biunion::of(Any);
        other.at_ref(biunion::Left).expects::<usize>();
        other.at_ref(biunion::Right).expects::<usize>();
        let _reader: work::Reader<Message<usize, SignalType>> = other.reader()?;
        Ok(())
    }

    build(WriterBuffer::<Message<_, usize>, DefaultThread>::new()).unwrap();
}

/// Takes any data, so that the graph has to say which.
struct Any;

impl<DataType, SideType: Multiplicity> crate::Send<DataType, SideType> for Any {
    fn send(&mut self, _: DataType) -> Result<(), Error> {
        Ok(())
    }
}

impl crate::Next<usize> for Any {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(None)
    }
}

impl crate::Flush for Any {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl<LeftType, RightType> crate::BiunionRoutine<LeftType, RightType, usize> for Any {}
