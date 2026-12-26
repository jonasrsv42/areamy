use crate::error::Error;
use crate::message::Message;
use crate::node::io::collect_marked;
use crate::reader::Reader;
use crate::signal::{Origin, Trackable};
use crate::work::Sink;
use core::fmt::Debug;

/// A [LineIo](crate::LineIo) for a biunion. Write to either side and read the one output.
pub struct BiunionIo<LeftWriterType, RightWriterType, ReaderType>
where
    LeftWriterType: Sink,
    RightWriterType: Sink,
    ReaderType: Reader,
{
    pub left: LeftWriterType,
    pub right: RightWriterType,
    pub output: ReaderType,
}

impl<LeftWriterType, RightWriterType, ReaderType>
    BiunionIo<LeftWriterType, RightWriterType, ReaderType>
where
    LeftWriterType: Sink,
    RightWriterType: Sink,
    ReaderType: Reader,
{
    pub fn new(
        left: LeftWriterType,
        right: RightWriterType,
        output: ReaderType,
    ) -> BiunionIo<LeftWriterType, RightWriterType, ReaderType> {
        Self {
            left,
            right,
            output,
        }
    }

    pub fn read(&mut self) -> Result<ReaderType::Message, Error> {
        self.output.read()
    }

    pub fn left_push(&mut self, msg: LeftWriterType::Message) -> Result<(), Error> {
        self.left.push(msg)?;
        Ok(())
    }

    pub fn right_push(&mut self, msg: RightWriterType::Message) -> Result<(), Error> {
        self.right.push(msg)?;
        Ok(())
    }

    /// No more input. You can read what still comes out, and after that reads return `Closed`.
    ///
    /// Closing does not flush, so what a routine still holds on to is lost. Push a Flush first if
    /// you need it.
    pub fn close(&mut self) -> Result<(), Error> {
        self.left.close()?;
        self.right.close()
    }
}

impl<LeftWriterType, RightWriterType, ReaderType> Drop
    for BiunionIo<LeftWriterType, RightWriterType, ReaderType>
where
    LeftWriterType: Sink,
    RightWriterType: Sink,
    ReaderType: Reader,
{
    fn drop(&mut self) {
        let _ = self.close();
    }
}

impl<LeftType, RightType, OutType, OriginType, LeftWriterType, RightWriterType, ReaderType>
    BiunionIo<LeftWriterType, RightWriterType, ReaderType>
where
    LeftType: Send,
    RightType: Debug + Send,
    OutType: Debug + Send,
    OriginType: Origin + Clone + Send + Sync,
    LeftWriterType: Sink<Message = Message<LeftType, Trackable<OriginType>>>,
    RightWriterType: Sink<Message = Message<RightType, Trackable<OriginType>>>,
    ReaderType: Reader<Message = Message<OutType, Trackable<OriginType>>>,
{
    /// Read until a marker that you have pushed comes out. [BiunionIo::left_mark] and
    /// [BiunionIo::right_mark] push it for you.
    ///
    /// It returns once no other copy of the marker is left in the graph, so don't hold on to one or
    /// it waits forever.
    pub fn mark(&mut self, trackable: Trackable<OriginType>) -> Result<Vec<OutType>, Error> {
        collect_marked(|| self.output.read(), &trackable, 2..=2)
    }

    pub fn right_mark(&mut self, origin: OriginType) -> Result<Vec<OutType>, Error> {
        let trackable = Trackable::new(origin);
        self.right_push(Message::Marker(trackable.clone()))?;
        self.mark(trackable)
    }

    pub fn left_mark(&mut self, origin: OriginType) -> Result<Vec<OutType>, Error> {
        let trackable = Trackable::new(origin);
        self.left_push(Message::Marker(trackable.clone()))?;
        self.mark(trackable)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::node::biunion::routine::tests::MockBiunion;
    use crate::tests::support::ends;
    use crate::work;
    use crate::{At, Reads, Writes, biunion};

    #[test]
    fn readers_biunion_read() {
        ends(|| {
            let biun = work::Biunion::of(MockBiunion::new());

            let left_writer = biun.at_ref(biunion::Left).writer().unwrap();
            let right_writer = biun.at_ref(biunion::Right).writer().unwrap();

            let output = biun.reader().unwrap();

            let mut reader = BiunionIo::new(left_writer, right_writer, output);

            reader.left_push(Message::Data(1)).unwrap();
            reader.right_push(Message::Data(2)).unwrap();

            assert_eq!(reader.read().unwrap(), Message::Data(2));
            assert_eq!(reader.read().unwrap(), Message::Data(7));

            reader.left_push(Message::Flush("left".into())).unwrap();
            reader.right_push(Message::Flush("right".into())).unwrap();

            assert_eq!(reader.read().unwrap(), Message::Flush("left".into()));
            assert_eq!(reader.read().unwrap(), Message::Flush("right".into()));

            reader.left_push(Message::Data(2)).unwrap();
            reader.right_push(Message::Data(1)).unwrap();

            assert_eq!(reader.read().unwrap(), Message::Data(4));
            assert_eq!(reader.read().unwrap(), Message::Data(4));
        });
    }
}
