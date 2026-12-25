use crate::error::Error;
use crate::graph::Outlet;

mod default;

/// [`TryPushable`] is an [Outlet] that never blocks. If there is no room we get the message back
/// and decide ourselves what to do with it.
pub trait TryPushable: Outlet {
    /// When implementing this, take care to tell [TryPush::Full] and [TryPush::Stuck] apart for
    /// each producer. If we always answer `Full` then a producer that retries will spin, and if we
    /// always answer `Stuck` it may end up waiting for a consumer that is waiting for it.
    fn try_push(&mut self, msg: Self::Message) -> Result<TryPush<Self::Message>, Error>;
}

/// What happened to a message we tried to push.
#[must_use = "a refused message must be kept (parked) or it is lost"]
#[derive(Debug, PartialEq)]
pub enum TryPush<MessageType> {
    /// It is gone and we don't have to think about it anymore.
    Pushed,
    /// No room, but it is worth trying again. We get this the first time we are refused, and when
    /// the consumer has made some progress since the last time.
    Full(MessageType),
    /// No room, and the consumer has made no progress since we were last refused. We should wait
    /// before trying again, otherwise we would just spin.
    Stuck(MessageType),
}

impl<MessageType> TryPush<MessageType> {
    /// The handed-back message, `Full` or `Stuck` alike; `None` if the sink took it.
    pub fn refused(self) -> Option<MessageType> {
        match self {
            TryPush::Pushed => None,
            TryPush::Full(message) | TryPush::Stuck(message) => Some(message),
        }
    }
}
