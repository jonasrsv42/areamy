use crate::error::Error;
use crate::message::Message;
use crate::node::io::collect_marked;
use crate::reader::Reader;
use crate::signal::{Origin, Trackable};
use crate::thread::{DefaultThread, ThreadId};
use crate::work::Sink;
use crate::work::Workable;
use core::fmt::Debug;

/// The input and both outputs of a bifurcation in one place, and the node too, since reading a side
/// has to run it.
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
    /// `workable` is what we run to give the readers something to read.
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
    /// Run the node until the left side has something to read, waiting for input if we have to.
    /// What the right side gets meanwhile stays there for [BifurcationIo::right_read].
    ///
    /// The readers have to buffer, since one like [pull::Reader](crate::pull::Reader) never has
    /// anything waiting for us.
    pub fn left_read(&mut self) -> Result<LeftReaderType::Message, Error> {
        work_until_read(&mut self.left, &mut self.workable)
    }

    /// [BifurcationIo::left_read], but for the right side.
    pub fn right_read(&mut self) -> Result<RightReaderType::Message, Error> {
        work_until_read(&mut self.right, &mut self.workable)
    }

    pub fn push(&mut self, object: WriterType::Message) -> Result<(), Error> {
        self.input.push(object)?;
        Ok(())
    }

    /// No more input. You can read what still comes out, and after that reads return `Closed`.
    ///
    /// Closing does not flush, so what a routine still holds on to is lost. Push a Flush first if
    /// you need it.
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
    InType: Send,
    Left: Debug + Send,
    Right: Debug + Send,
    OriginType: Origin + Clone + Send + Sync,
    WriterType: Sink<Message = Message<InType, Trackable<OriginType>>>,
    LeftReaderType: Reader<Message = Message<Left, Trackable<OriginType>>>,
    RightReaderType: Reader<Message = Message<Right, Trackable<OriginType>>>,
    ThreadIdType: ThreadId,
{
    pub fn left_mark(&mut self, origin: OriginType) -> Result<Vec<Left>, Error> {
        let trackable = Trackable::new(origin);
        self.input.push(Message::Marker(trackable.clone()))?;
        collect_marked(|| self.left_read(), &trackable, ..=3)
    }

    pub fn right_mark(&mut self, origin: OriginType) -> Result<Vec<Right>, Error> {
        let trackable = Trackable::new(origin);
        self.input.push(Message::Marker(trackable.clone()))?;
        collect_marked(|| self.right_read(), &trackable, ..=3)
    }
}

/// One run of the node may only feed the other side, so we keep going until ours has something.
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
    use crate::node::line::routine::tests::MockLine;
    use crate::tests::support::ends;
    use crate::work;
    use crate::{At, Pushable, Tees, Via, Writes, bifurcation};

    #[test]
    fn reading_one_side_works_past_output_for_the_other() {
        ends(|| {
            let mut bifur = work::Bifurcation::of(MockBifurcation::new());
            let mut writer = bifur.writer().unwrap();
            let left = bifur.at_mut(bifurcation::Left).tee().unwrap();
            let line = work::Line::of(MockLine::new());
            let mut line = bifur.at(bifurcation::Right).via(line).unwrap();
            // The line has input of its own, so its first round gives the left nothing.
            line.writer().unwrap().push(Message::Data(1)).unwrap();
            writer.push(Message::Data(1)).unwrap();
            let right = line.tee().unwrap();

            let mut io = BifurcationIo::new(writer, left, right, line);
            assert_eq!(io.left_read().unwrap(), Message::Data(2));
        });
    }

    #[test]
    fn readers_bifurcation_read() {
        ends(|| {
            // Same as in sync node.
            let mut bifur = work::Bifurcation::of(MockBifurcation::new());

            let writer = bifur.writer().unwrap();

            let left_reader = bifur.at_mut(bifurcation::Left).tee().unwrap();
            let right_reader = bifur.at_mut(bifurcation::Right).tee().unwrap();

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
        });
    }
}
