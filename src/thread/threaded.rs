use crate::thread::ThreadId;

/// A unit of computation threaded into the graph: a thread schedules it, directly or through its
/// owner.
///
/// Its [ThreadId](Threaded::ThreadId) is a marker that colors it. The color is stated by the
/// node's type or where the node meets a thread, and bubbles along owning connections: an owner
/// schedules what it owns, so both have one color. Data connections don't carry it.
///
/// As a node also moves into its one owner, coloring rules out at compile time:
///
/// - Orphaned nodes: no color reaches them. A node with a color can still be dropped unscheduled.
/// - Scheduling overlap: a second owner, or an owner or thread of another color.
/// - Scheduling contention: a tree of owners is wired in one color and moves to its thread whole,
///   so trees meet only at data connections.
///
/// A color is a type, not an OS thread: nothing checks which one runs it, or that only one does.
///
/// ```compile_fail,E0283
/// # include!("../graph/misuse/routines.rs");
/// # use areamy::{Pushes, Streams, Via, Writes, work::Line};
/// # areamy::thread_id!(Audio);
/// # fn main() -> Result<(), areamy::error::Error> {
/// # let mic = Line::of(pass());
/// # let _input = mic.writer()?;
/// let mut encoder = mic.via(Line::of(pass()))?;
/// let meter = Line::of(pass());
/// encoder.pushes(&meter)?;
/// let _audio = encoder.stream::<Audio>(); // colors `encoder` and `mic`, but not `meter`
/// # Ok(())
/// # }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` names no thread",
    note = "a node type of your own names its thread: `impl Threaded for MyNode {{ type ThreadId = ..; }}`"
)]
pub trait Threaded {
    /// The node's color.
    type ThreadId: ThreadId;
}

impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
