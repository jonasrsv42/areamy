use super::shared::Shared;
use crate::error::Error;
use crate::fatal;
use crate::node::routine::Accept;
use crate::poll::future::deadline::Deadline;
use alloc::rc::Rc;
use core::future::{Future, poll_fn};
use core::mem;
use core::task::{Context, Poll};
use core::time::Duration;

/// Where the async fn writes its output.
pub struct Sender<T>(pub(super) Rc<Shared<T>>);

impl<T> Clone for Sender<T> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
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
    ///
    /// The timeout polls the node again, and not this future. So inside a `FuturesUnordered` it may
    /// not fire, see [sleep](fn@crate::poll::sleep).
    pub fn send_with_timeout(
        &self,
        item: T,
        timeout: Duration,
    ) -> impl Future<Output = Result<Option<T>, Error>> + '_ {
        let mut item = Some(item);
        let mut deadline = Deadline::after(timeout);
        poll_fn(move |cx| {
            // A send that waits leaves the item here, so we can hand it back when time runs out.
            match deadline.poll(self.poll_send(&mut item, cx), &self.0.timer) {
                Poll::Ready(Some(sent)) => Poll::Ready(sent.map(|()| None)),
                Poll::Ready(None) => Poll::Ready(Ok(item.take())),
                Poll::Pending => Poll::Pending,
            }
        })
    }

    /// [Self::send] for code that can't await. If the queue is full you get `item` back, and nobody
    /// wakes you when there is room.
    pub fn try_send(&self, item: T) -> Result<Accept<T>, Error> {
        let armed = {
            let mut inner = self.0.borrow()?;
            if self
                .0
                .bound
                .is_some_and(|bound| inner.buffer.len() >= bound.get())
            {
                return Ok(Accept::Full(item));
            }
            inner.buffer.push_back(item);
            mem::take(&mut inner.armed)
        };
        if armed {
            self.0.output.wake();
        }
        Ok(Accept::Accepted)
    }

    /// Queue `item`, taking it out of the option. If the queue is full we leave it there and park.
    fn poll_send(&self, item: &mut Option<T>, cx: &Context<'_>) -> Poll<Result<(), Error>> {
        // Checked before we look for room, since a send that is done must not park.
        let Some(value) = item.take() else {
            return Poll::Ready(Err(fatal!("send polled after it resolved")));
        };
        match self.try_send(value) {
            Ok(Accept::Accepted) => Poll::Ready(Ok(())),
            // Nothing else runs on this thread before we have parked, so the next pop sees it.
            Ok(Accept::Full(value)) => match self.0.borrow() {
                Ok(mut inner) => {
                    inner.waiters.park(cx.waker(), &self.0.home);
                    *item = Some(value);
                    Poll::Pending
                }
                Err(e) => Poll::Ready(Err(e)),
            },
            Err(e) => Poll::Ready(Err(e)),
        }
    }
}
