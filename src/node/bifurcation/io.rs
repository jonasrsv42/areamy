use crate::error::Error;
use crate::message::Message;
use crate::node::io::collect_until;
use crate::reader::Reader;
use crate::signal::{Origin, Trackable};
use crate::thread::{DefaultThread, ThreadId};
use crate::work::Sink;
use crate::work::Workable;
use core::fmt::Debug;

pub struct BifurcationIo<
    'params,
    WriterType,
    LeftReaderType,
    RightReaderType,
    ThreadIdType = DefaultThread,
> where
    WriterType: Sink,
    LeftReaderType: Reader,
    RightReaderType: Reader,
    ThreadIdType: ThreadId,
{
    pub input: WriterType,
    pub left: LeftReaderType,
    pub right: RightReaderType,
    pub workable: Box<dyn Workable<ThreadId = ThreadIdType> + 'params>,
}

impl<'params, WriterType, LeftReaderType, RightReaderType>
    BifurcationIo<'params, WriterType, LeftReaderType, RightReaderType, DefaultThread>
where
    WriterType: Sink,
    LeftReaderType: Reader,
    RightReaderType: Reader,
{
    /// `workable` is the node the readers tee from; [BifurcationIo::left_read] /
    /// [BifurcationIo::right_read] drive it.
    pub fn new(
        input: WriterType,
        left: LeftReaderType,
        right: RightReaderType,
        workable: impl Workable<ThreadId = DefaultThread> + 'params,
    ) -> BifurcationIo<'params, WriterType, LeftReaderType, RightReaderType, DefaultThread> {
        Self {
            input,
            left,
            right,
            workable: Box::new(workable),
        }
    }
}

impl<'params, WriterType, LeftReaderType, RightReaderType, ThreadIdType>
    BifurcationIo<'params, WriterType, LeftReaderType, RightReaderType, ThreadIdType>
where
    WriterType: Sink,
    LeftReaderType: Reader,
    RightReaderType: Reader,
    ThreadIdType: ThreadId,
{
    /// Works the node until its left side has a message, waiting for input if needed. What the
    /// right side gets meanwhile stays buffered.
    pub fn left_read(&mut self) -> Result<LeftReaderType::Message, Error> {
        work_until_read(&mut self.left, &mut self.workable)
    }

    /// [BifurcationIo::left_read] for the right side.
    pub fn right_read(&mut self) -> Result<RightReaderType::Message, Error> {
        work_until_read(&mut self.right, &mut self.workable)
    }

    pub fn push(&mut self, object: WriterType::Message) -> Result<(), Error> {
        self.input.push(object)?;
        Ok(())
    }

    /// Close the input writer.
    pub fn close(&mut self) -> Result<(), Error> {
        self.input.close()
    }
}

impl<'params, WriterType, LeftReaderType, RightReaderType, ThreadIdType> Drop
    for BifurcationIo<'params, WriterType, LeftReaderType, RightReaderType, ThreadIdType>
where
    WriterType: Sink,
    LeftReaderType: Reader,
    RightReaderType: Reader,
    ThreadIdType: ThreadId,
{
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl<
    'params,
    InType,
    Left,
    Right,
    OriginType,
    WriterType,
    LeftReaderType,
    RightReaderType,
    ThreadIdType,
> BifurcationIo<'params, WriterType, LeftReaderType, RightReaderType, ThreadIdType>
where
    InType: Send + Sync,
    Left: Debug + Send + Sync,
    Right: Debug + Send + Sync,
    OriginType: Origin + Clone + Send + Sync,
    WriterType: Sink<Message = Message<InType, Trackable<OriginType>>>,
    LeftReaderType: Reader<Message = Message<Left, Trackable<OriginType>>>,
    RightReaderType: Reader<Message = Message<Right, Trackable<OriginType>>>,
    ThreadIdType: ThreadId,
{
    pub fn left_mark(&mut self, origin: OriginType) -> Result<Vec<Left>, Error> {
        let trackable = Trackable::new(origin);
        self.input.push(Message::Marker(trackable.clone()))?;
        collect_until(
            || self.left_read(),
            |message| match message {
                Message::Marker(back) => *back == trackable && trackable.active() <= 3,
                _ => false,
            },
        )
    }

    pub fn right_mark(&mut self, origin: OriginType) -> Result<Vec<Right>, Error> {
        let trackable = Trackable::new(origin);
        self.input.push(Message::Marker(trackable.clone()))?;
        collect_until(
            || self.right_read(),
            |message| match message {
                Message::Marker(back) => *back == trackable && trackable.active() <= 3,
                _ => false,
            },
        )
    }
}

/// Works the node until `side` has a message: a round may give output only to the other side.
fn work_until_read<ReaderType: Reader>(
    side: &mut ReaderType,
    workable: &mut impl Workable,
) -> Result<ReaderType::Message, Error> {
    loop {
        if let Some(message) = side.poll()? {
            return Ok(message);
        }
        workable.work()?;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::bifurcation::routine::tests::MockBifurcation;
    use crate::tests::support::{DEADLINE, deadline};
    use crate::work;
    use crate::{At, BifurcationRoutine, Tees, Writes, bifurcation};

    /// Sends even numbers left and odd ones right.
    struct ByParity(Option<usize>);

    impl crate::Send<usize> for ByParity {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.0 = Some(message);
            Ok(())
        }
    }

    impl crate::Next<usize, bifurcation::Left> for ByParity {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.0.take_if(|value| *value % 2 == 0))
        }
    }

    impl crate::Next<usize, bifurcation::Right> for ByParity {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.0.take_if(|value| *value % 2 == 1))
        }
    }

    impl crate::Flush for ByParity {
        fn flush(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    impl BifurcationRoutine<usize, usize, usize> for ByParity {}

    #[test]
    fn reading_one_side_works_past_output_for_the_other() {
        let _deadline = deadline(DEADLINE);
        let mut bifur = work::Bifurcation::of(ByParity(None));
        let writer = bifur.writer().unwrap();
        let left = bifur.at_mut::<bifurcation::Left>().tee().unwrap();
        let right = bifur.at_mut::<bifurcation::Right>().tee().unwrap();
        let mut io = BifurcationIo::new(writer, left, right, bifur);

        for value in [1, 2, 4, 3] {
            io.push(Message::Data(value)).unwrap();
        }

        assert_eq!(io.left_read().unwrap(), Message::Data(2));
        assert_eq!(io.right_read().unwrap(), Message::Data(1));
        assert_eq!(io.right_read().unwrap(), Message::Data(3));
        assert_eq!(io.left_read().unwrap(), Message::Data(4));
    }

    #[test]
    fn readers_bifurcation_read() {
        // Same as in sync node.
        let mut bifur = work::Bifurcation::of(MockBifurcation::new());

        let writer = bifur.writer().unwrap();

        let left_reader = bifur.at_mut::<bifurcation::Left>().tee().unwrap();
        let right_reader = bifur.at_mut::<bifurcation::Right>().tee().unwrap();

        let mut reader = BifurcationIo::new(writer, left_reader, right_reader, bifur);

        // Add one flush
        reader.push(Message::Data(1)).unwrap();
        reader.push(Message::Data(2)).unwrap();

        assert_eq!(reader.left_read().unwrap(), Message::Data(2));
        assert_eq!(reader.left_read().unwrap(), Message::Data(5));

        reader.push(Message::Flush("hi".into())).unwrap();

        assert_eq!(reader.right_read().unwrap(), Message::Data(3));
        assert_eq!(reader.right_read().unwrap(), Message::Data(7));

        assert_eq!(reader.right_read().unwrap(), Message::Flush("hi".into()));
        assert_eq!(reader.left_read().unwrap(), Message::Flush("hi".into()));

        reader.push(Message::Data(2)).unwrap();

        assert_eq!(reader.left_read().unwrap(), Message::Data(4));
        assert_eq!(reader.right_read().unwrap(), Message::Data(6));
    }
}
