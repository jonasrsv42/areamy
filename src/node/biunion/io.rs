use crate::error::Error;
use crate::message::Message;
use crate::reader::Reader;
use crate::signal::{Origin, Trackable};
use crate::work::Sink;
use core::fmt::Debug;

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

    /// Close both left and right writers.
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
    LeftType: Send + Sync,
    RightType: Debug + Send + Sync,
    OutType: Debug + Send + Sync,
    OriginType: Origin + Clone + Send + Sync,
    LeftWriterType: Sink<Message = Message<LeftType, Trackable<OriginType>>>,
    RightWriterType: Sink<Message = Message<RightType, Trackable<OriginType>>>,
    ReaderType: Reader<Message = Message<OutType, Trackable<OriginType>>>,
{
    pub fn mark(&mut self, trackable: Trackable<OriginType>) -> Result<Vec<OutType>, Error> {
        let mut datas: Vec<OutType> = Vec::new();
        loop {
            let object = self.output.read()?;

            match object {
                Message::Data(data) => datas.push(data),
                Message::Flush(_) => (),
                Message::Marker(trackable_) => {
                    if trackable_ == trackable && trackable.active() == 2 {
                        return Ok(datas);
                    }
                }
            }
        }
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
    use crate::tests::support::{DEADLINE, deadline};
    use crate::work;
    use crate::{At, Reads, Writes, biunion};

    #[test]
    fn readers_biunion_read() {
        let _deadline = deadline(DEADLINE);
        let biun = work::Biunion::of(MockBiunion::new());

        let left_writer = biun.at_ref::<biunion::Left>().writer().unwrap();
        let right_writer = biun.at_ref::<biunion::Right>().writer().unwrap();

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
    }
}
