use crate::poll::thread::Thread;
use crate::thread::ThreadId;

/// Options that have to be known before a node exists, such as a bound. Once a producer can push to
/// the node it is too late to change it.
pub struct Builder<'thread, 'params, ThreadIdType: ThreadId> {
    pub(crate) thread: &'thread mut Thread<'params, ThreadIdType>,
}

impl<'params, ThreadIdType: ThreadId> Thread<'params, ThreadIdType> {
    /// Start a node that needs options. Without any we can make the node from the thread directly.
    pub fn builder(&mut self) -> Builder<'_, 'params, ThreadIdType> {
        Builder { thread: self }
    }
}
