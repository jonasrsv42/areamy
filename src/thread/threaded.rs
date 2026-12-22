use crate::thread::ThreadId;

/// Something that lives on one thread, named by its [ThreadId]: a node, or a boxed one.
///
/// An owner and what it owns are threaded alike. What only exchanges data may live on different
/// threads.
pub trait Threaded {
    /// The thread it lives on.
    type ThreadId: ThreadId;
}

/// A box lives where its content does.
impl<ThreadedType: Threaded + ?Sized> Threaded for Box<ThreadedType> {
    type ThreadId = ThreadedType::ThreadId;
}
