use crate::error::Error;
use crate::graph;
use crate::graph::marker::Connection;
use crate::message::Message;
use crate::node::line::pull::Line;
use crate::node::line::routine::LineRoutine;
use crate::signal::Origin;
use crate::thread::Threaded;

mod default;

/// [`Pullable`] combines [crate::work::Workable] and [crate::graph::Pushable] in being both a
/// scheduling and dataflow [Connection]. Scheduled, it yields a [Pullable::Message], usually a
/// [Message<DataType, SignalType>].
///
/// A [Pullable] is less flexible but is useful to declare line segments in the graph. It lets
/// us skip the synchronization parts of [crate::graph::Pushable] connections.
///
/// TL;DR it lets us skip a few mutexes, condvars and moves.
pub trait Pullable: Threaded + Send + Connection {
    /// The [graph::Message] this [Pullable] yields
    type Message: graph::Message + Send + Sync;

    fn pull(&mut self) -> Result<Self::Message, Error>;

    /// [`Pullable::then`] creates a [Pullable] connection. The child takes ownership
    /// of the parent. This connection does not use synchronization or dynamic dispatch
    /// and is well suited for line segments in the graph where performance is necessary
    /// and where synchronization or message passing could be a overhead.
    ///
    /// ```ignore
    /// let frontend = root.then(Framer::new()).then(Mel::new());
    /// ```
    fn then<InType, OutType, SignalType, RoutineType>(
        self,
        routine: RoutineType,
    ) -> Line<InType, OutType, SignalType, Self::ThreadId, RoutineType, Self>
    where
        Self: Sized + Pullable<Message = Message<InType, SignalType>>,
        InType: Send + Sync,
        OutType: Send + Sync,
        SignalType: Origin + Send + Sync,
        RoutineType: LineRoutine<InType, OutType>,
    {
        Line::new(routine, self)
    }
}
