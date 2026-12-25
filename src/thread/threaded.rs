use crate::thread::ThreadId;

/// [`Threaded`] gives a node a color. The color is a [ThreadId], and a thread only schedules nodes
/// of its own color.
///
/// The color bubbles along ownership: a node schedules the nodes it owns, hence they all get the
/// same color. Pushing data doesn't carry the color along, so data can cross between threads.
///
/// This lets the compiler catch a node that no color reaches, since no thread would ever schedule
/// it, and a node that two threads of different color would contend for. But a color is only a type,
/// so nothing checks which OS thread it ends up on.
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
    /// The group of threads that is allowed to schedule this node, i.e. its color.
    type ThreadId: ThreadId;
}

impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
