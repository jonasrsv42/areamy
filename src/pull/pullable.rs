use crate::error::Error;
use crate::graph;
use crate::message::Message;
use crate::node::line::pull::Line;
use crate::node::line::routine::LineRoutine;
use crate::signal::Origin;
use crate::thread::Threaded;

mod default;

/// [`Pullable`] combines [crate::work::Workable] and [crate::graph::Pushable] in being both a
/// scheduling and dataflow connection. As with [crate::work::Workable] only the thread of its
/// [Threaded::ThreadId] may schedule it, and when we do it yields a [Pullable::Message].
///
/// A [Pullable] is less flexible but is useful to declare line segments in the graph. It lets
/// us skip the synchronization parts of [crate::graph::Pushable] connections.
///
/// TL;DR it lets us skip a few mutexes, condvars and moves.
pub trait Pullable: Threaded + Send {
    type Message: graph::Message + Send;

    /// Get the next message, pulling on the nodes before us until there is one. `Closed` once there
    /// are no more.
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
        InType: Send,
        OutType: Send,
        SignalType: Origin + Send + Sync,
        RoutineType: LineRoutine<InType, OutType>,
    {
        Line::new(routine, self)
    }
}
