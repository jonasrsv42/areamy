use crate::error::Error;
use crate::graph::{self, Downstream, Edge, Out};
use crate::message::Message;
use crate::node::line::routine::LineRoutine;
use crate::pull::Pullable;
use crate::signal::Origin;
use crate::thread::Threaded;
use core::marker::PhantomData;

/// [`Line`] with a [Pullable] connection that avoids dynamic dispatch.
/// The line node is well suited to be included in line segments of a graph
/// where synchronization is not necessary. It will [Pullable::pull] its parent
/// and process its [LineRoutine] until it produces some output.
///
/// [`Line::of`] makes one without a parent, and `via` gives it one. The parent is part of its type,
/// so a line can't be pulled before it has one.
///
/// ```ignore
/// let frontend = source.via(Line::of(Framer::new()))?.via(Line::of(Mel::new()))?;
/// ```
pub struct Line<InType, OutType, SignalType, LineRoutineType, PullableType = Unattached> {
    /// The [LineRoutine] worker in our node, responsible for transforming input when
    /// scheduled.
    pub worker: LineRoutineType,

    pub pullable: PullableType,

    /// A Flush that waits until the routine has nothing more to send.
    pending: Option<SignalType>,

    // A routine may take and give several types, these are the ones of this line.
    types: PhantomData<fn() -> (InType, OutType)>,
}

/// The parent of a [Line] that has none yet.
pub struct Unattached;

impl<InType, OutType, SignalType, LineRoutineType>
    Line<InType, OutType, SignalType, LineRoutineType>
where
    LineRoutineType: LineRoutine<InType, OutType>,
{
    /// A line without a parent, see [Line].
    pub fn of(worker: LineRoutineType) -> Self {
        Line {
            worker,
            pullable: Unattached,
            pending: None,
            types: PhantomData,
        }
    }
}

/// The line comes back with its parent in its type, so pulling is still static dispatch.
impl<InType, OutType, SignalType, LineRoutineType, UpstreamType> Downstream<UpstreamType>
    for Line<InType, OutType, SignalType, LineRoutineType>
where
    SignalType: Origin,
    UpstreamType: Pullable<Message = Message<InType, SignalType>>,
{
    type Out = Line<InType, OutType, SignalType, LineRoutineType, UpstreamType>;

    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        Ok(Line {
            worker: self.worker,
            pullable: upstream,
            pending: self.pending,
            types: PhantomData,
        })
    }
}

impl<InType, OutType, SignalType, LineRoutineType, PullableType> graph::Node
    for Line<InType, OutType, SignalType, LineRoutineType, PullableType>
{
}

/// A line runs on the thread of its parent.
impl<InType, OutType, SignalType, LineRoutineType, PullableType> Threaded
    for Line<InType, OutType, SignalType, LineRoutineType, PullableType>
where
    PullableType: Threaded,
{
    type ThreadId = PullableType::ThreadId;
}

impl<InType, OutType, SignalType, LineRoutineType, PullableType> Edge<Out>
    for Line<InType, OutType, SignalType, LineRoutineType, PullableType>
where
    SignalType: Origin,
    // The message doesn't need this. Without it every `via` after a wrong routine repeats its error.
    LineRoutineType: LineRoutine<InType, OutType>,
{
    type Message = Message<OutType, SignalType>;
}

impl<InType, OutType, SignalType, LineRoutineType, PullableType> Pullable
    for Line<InType, OutType, SignalType, LineRoutineType, PullableType>
where
    OutType: Send,
    SignalType: Origin,
    LineRoutineType: LineRoutine<InType, OutType>,
    PullableType: Pullable<Message = Message<InType, SignalType>>,
{
    /// What the routine already has goes first, then a waiting Flush, then new input from
    /// [Line::pullable]. That order is what keeps a Flush behind the data it flushed out.
    fn pull(&mut self) -> Result<Self::Message, Error> {
        loop {
            if let Some(data) = self.worker.next()? {
                return Ok(Message::Data(data));
            }

            if let Some(origin) = self.pending.take() {
                return Ok(Message::Flush(origin));
            }

            match self.pullable.pull()? {
                Message::Data(data) => self.worker.send(data)?,
                Message::Flush(origin) => {
                    self.worker.flush()?;
                    self.pending = Some(origin);
                }
                Message::Marker(origin) => return Ok(Message::Marker(origin)),
            }
        }
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::node::line::routine::tests::{AccMockLine, MockLine, MockWaitLine};
    use crate::pull::Reader;
    use crate::tests::support::ends;
    use crate::work::Writer;
    use crate::writer::pull::WriterBuffer;
    use crate::{Pushable, Via, Writes};

    #[test]
    fn line_accumulating_node_works() {
        ends(|| {
            let buffer = WriterBuffer::new();
            let mut writer = buffer.writer().unwrap();
            let line = buffer.via(Line::of(AccMockLine::new())).unwrap();
            let mut reader = Reader::new(line);

            // Add one flush
            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Data(2)).unwrap();

            assert_eq!(reader.pull().unwrap(), Message::Data(vec![1, 2]));
        });
    }

    #[test]
    fn line_wait_node_mark_waits() {
        ends(|| {
            let buffer = WriterBuffer::new();
            let mut writer = buffer.writer().unwrap();

            let line = buffer.via(Line::of(MockWaitLine::new(4))).unwrap();
            let mut reader = Reader::new(line);

            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Data(2)).unwrap();
            writer.push(Message::Data(3)).unwrap();

            // Send a marker
            writer.push(Message::Marker("no_output".into())).unwrap();
            // We get marker because no output is ready.
            assert_eq!(reader.pull().unwrap(), Message::Marker("no_output".into()));

            // Send data so that node releases all data.
            writer.push(Message::Data(4)).unwrap();

            // Send marker.
            writer.push(Message::Marker("output!".into())).unwrap();

            // Now we get all data in order and marker last.
            assert_eq!(reader.pull().unwrap(), Message::Data(1));
            assert_eq!(reader.pull().unwrap(), Message::Data(2));
            assert_eq!(reader.pull().unwrap(), Message::Data(3));
            assert_eq!(reader.pull().unwrap(), Message::Data(4));
            // The marker will arrive last!
            assert_eq!(reader.pull().unwrap(), Message::Marker("output!".into()));
        });
    }

    #[test]
    fn line_wait_node_flush_waits() {
        ends(|| {
            let buffer = WriterBuffer::new();
            let mut writer = buffer.writer().unwrap();

            let line = buffer.via(Line::of(MockWaitLine::new(4))).unwrap();
            let mut reader = Reader::new(line);

            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Data(2)).unwrap();
            writer.push(Message::Data(3)).unwrap();
            writer.push(Message::Flush("force_output".into())).unwrap();

            assert_eq!(reader.pull().unwrap(), Message::Data(1));
            assert_eq!(reader.pull().unwrap(), Message::Data(2));
            assert_eq!(reader.pull().unwrap(), Message::Data(3));
            // The flush will arrive last!
            assert_eq!(
                reader.pull().unwrap(),
                Message::Flush("force_output".into())
            );
        });
    }

    #[test]
    fn line_nosync_respects_signal_ordering() {
        ends(|| {
            let buffer = WriterBuffer::new();
            let mut writer = Writer::of(&buffer).unwrap();

            let line1 = buffer.via(Line::of(MockLine::new())).unwrap();
            let line2 = line1.via(Line::of(MockLine::new())).unwrap();
            let mut reader = Reader::new(line2);

            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Flush(1)).unwrap();
            writer.push(Message::Data(2)).unwrap();
            writer.push(Message::Flush(2)).unwrap();
            writer.push(Message::Data(3)).unwrap();
            writer.push(Message::Marker(3)).unwrap();
            writer.push(Message::Data(4)).unwrap();
            writer.push(Message::Flush(4)).unwrap();

            assert_eq!(reader.pull().unwrap(), Message::Data(4));
            assert_eq!(reader.pull().unwrap(), Message::Flush(1));
            assert_eq!(reader.pull().unwrap(), Message::Data(8));
            assert_eq!(reader.pull().unwrap(), Message::Flush(2));
            assert_eq!(reader.pull().unwrap(), Message::Data(12));
            assert_eq!(reader.pull().unwrap(), Message::Marker(3));
            assert_eq!(reader.pull().unwrap(), Message::Data(40));
            assert_eq!(reader.pull().unwrap(), Message::Flush(4));
        });
    }
}
