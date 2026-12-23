use crate::thread::ThreadId;

/// A unit of computation threaded into the graph: a node that a thread schedules.
///
/// Its [ThreadId](Threaded::ThreadId) is a marker that colors the node. An owner schedules what it
/// owns, so an owning connection requires one color on both sides, and a thread takes only nodes
/// of its own. A connection that only exchanges data may cross colors. The color is named where a
/// node meets a thread and inferred from there along owning connections, never along data ones.
///
/// With each node moved into its one owner, the coloring rules out at compile time:
///
/// - Orphaned nodes: one that no named thread reaches has no color to infer, and doesn't compile.
///   One whose color is fixed where it is made can still be dropped unscheduled, with a
///   `#[must_use]` warning at most.
/// - Scheduling overlap: a node has one owner and one color, so no two threads schedule it.
/// - Scheduling contention: an owning tree is one color and one thread takes it whole, so threads
///   meet only at data connections.
///
/// A thread of another color refuses the node:
///
/// ```compile_fail,E0271
/// use areamy::{Connection, Streams, Threaded, Workable, error::Error, thread_id};
///
/// thread_id!(Audio, Network);
///
/// struct Mic;
/// impl Threaded for Mic {
///     type ThreadId = Audio;
/// }
/// # impl Connection for Mic {}
/// # impl Workable for Mic {
/// #     fn work(&mut self) -> Result<(), Error> {
/// #         Ok(())
/// #     }
/// # }
///
/// let _thread = Mic.stream::<Network>();
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` names no thread",
    note = "a node type of your own names its thread: `impl Threaded for MyNode {{ type ThreadId = ..; }}`"
)]
pub trait Threaded {
    /// The node's color: the thread that schedules it.
    type ThreadId: ThreadId;
}

impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
