use crate::thread::ThreadId;

/// Something that lives on one thread, named by its [ThreadId].
///
/// Whatever a thread schedules is threaded: [Workable](crate::work::Workable),
/// [Pullable](crate::pull::Pullable), [Pollable](crate::poll::Pollable) and
/// [AsyncParent](crate::poll::AsyncParent) build on it, and so does a
/// [Reader](crate::reader::Reader), which is driven from one thread. A box of any of them is
/// threaded like its content.
///
/// An owner and what it owns are threaded alike. What only exchanges data may live on different
/// threads.
#[diagnostic::on_unimplemented(
    message = "`{Self}` names no thread",
    note = "a node names its thread: `impl Threaded for {Self} {{ type ThreadId = ..; }}`"
)]
pub trait Threaded {
    /// The thread it lives on.
    type ThreadId: ThreadId;
}

/// A box lives where its content does.
impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
