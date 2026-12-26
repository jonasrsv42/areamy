use super::shared::Shared;
use crate::error::Error;
use crate::fatal;
use crate::node::routine::Accept;
use crate::poll::limit::deadline_after;
use alloc::rc::Rc;
use core::future::{Future, poll_fn};
use core::mem;
use core::pin::Pin;
use core::task::{Context, Poll};
use core::time::Duration;

/// Where the async fn writes its output.
pub struct Sender<T> {
    pub(super) shared: Rc<Shared<T>>,
}

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<T> Sender<T> {
    /// Send `item`, waiting for room if the queue is full. If you drop this while it waits then
    /// `item` is lost.
    pub fn send(&self, item: T) -> impl Future<Output = Result<(), Error>> + '_ {
        let mut item = Some(item);
        poll_fn(move |cx| self.poll_send(&mut item, cx))
    }

    /// Send `item`, but give up if there is no room within `timeout` of this call. Then you get
    /// `item` back, and `None` means that it was sent.
    pub fn send_with_timeout(
        &self,
        item: T,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<T>, Error>> + '_ {
        let mut item = Some(item);
        let mut alarm = self.shared.timers.alarm(deadline_after(timeout));
        poll_fn(move |cx| match self.poll_send(&mut item, cx) {
            Poll::Ready(sent) => Poll::Ready(sent.map(|()| None)),
            // A send that waits leaves the item here, so we can hand it back when time runs out.
            Poll::Pending => Pin::new(&mut alarm).poll(cx).map(|()| Ok(item.take())),
        })
    }

    /// [Self::send] for code that can't await. If the queue is full you get `item` back, and nobody
    /// wakes you when there is room.
    pub fn try_send(&self, item: T) -> Result<Accept<T>, Error> {
        let armed = {
            let mut inner = self.shared.borrow()?;
            if self
                .shared
                .bound
                .is_some_and(|bound| inner.buffer.len() >= bound.get())
            {
                return Ok(Accept::Full(item));
            }
            inner.buffer.push_back(item);
            mem::take(&mut inner.armed)
        };
        if armed {
            self.shared.output.wake();
        }
        Ok(Accept::Accepted)
    }

    /// Queue `item`, taking it out of the option. If the queue is full we leave it there and park.
    fn poll_send(&self, item: &mut Option<T>, cx: &Context<'_>) -> Poll<Result<(), Error>> {
        // Checked before we look for room, since a send that is done must not park.
        let Some(value) = item.take() else {
            return Poll::Ready(Err(fatal!("send polled again after it was done")));
        };
        match self.try_send(value) {
            Ok(Accept::Accepted) => Poll::Ready(Ok(())),
            // Nothing else runs on this thread before we have parked, so the next pop sees it.
            Ok(Accept::Full(value)) => match self.shared.borrow() {
                Ok(mut inner) => {
                    inner.waiters.park(cx.waker(), &self.shared.home);
                    *item = Some(value);
                    Poll::Pending
                }
                Err(e) => Poll::Ready(Err(e)),
            },
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}
