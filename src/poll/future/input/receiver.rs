use super::Input;
use super::shared::Shared;
use crate::closed;
use crate::error::Error;
use crate::poll::limit::deadline_after;
use alloc::rc::Rc;
use core::future::{Future, poll_fn};
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

/// Where the async fn reads its input. Clones share one queue, so an item goes to only one of them.
pub struct Receiver<T> {
    pub(super) shared: Rc<Shared<T>>,
}

impl<T> Clone for Receiver<T> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Receiver<T> {
    /// The next item. After [Input::Flush] there are no more, only `Err(Closed)`.
    pub fn recv(&self) -> impl Future<Output = Result<Input<T>, Error>> + '_ {
        poll_fn(|cx| self.poll_take(cx))
    }

    /// The next item, or `None` if nothing came within `timeout` of this call.
    pub fn recv_with_timeout(
        &self,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<Input<T>>, Error>> + '_ {
        let mut alarm = self.shared.timers.alarm(deadline_after(timeout));
        poll_fn(move |cx| match self.poll_take(cx) {
            Poll::Ready(item) => Poll::Ready(item.map(Some)),
            Poll::Pending => Pin::new(&mut alarm).poll(cx).map(|()| Ok(None)),
        })
    }

    /// Take an item, or park if there is none. We only wake the node after releasing the borrow.
    fn poll_take(&self, cx: &Context<'_>) -> Poll<Result<Input<T>, Error>> {
        let (item, refused) = {
            let mut inner = match self.shared.borrow() {
                Ok(inner) => inner,
                Err(e) => return Poll::Ready(Err(e)),
            };
            if inner.closed {
                return Poll::Ready(Err(closed!()));
            }
            let Some(item) = inner.buffer.pop_front() else {
                inner.waiters.park(cx.waker(), &self.shared.home);
                return Poll::Pending;
            };
            if matches!(item, Input::Flush) {
                inner.closed = true;
            }
            (item, mem::take(&mut inner.refused))
        };
        if refused {
            self.shared.input.wake();
        }
        Poll::Ready(Ok(item))
    }
}
