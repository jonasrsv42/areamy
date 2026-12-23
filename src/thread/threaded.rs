use crate::thread::ThreadId;

/// Something that lives on one thread, named by its [ThreadId].
///
/// An owner and what it owns are threaded alike. What only exchanges data may live on different
/// threads.
#[diagnostic::on_unimplemented(
    message = "`{Self}` names no thread",
    note = "a node type of your own names its thread: `impl Threaded for MyNode {{ type ThreadId = ..; }}`"
)]
pub trait Threaded {
    /// The thread it lives on.
    type ThreadId: ThreadId;
}

impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
