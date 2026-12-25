use core::future::{Future, poll_fn};
use core::pin::pin;
use core::task::Poll;

/// Which side of a [race](fn@race) won, with its value.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Either<A, B> {
    Left(A),
    Right(B),
}

/// Wait for whichever finishes first and drop the other. If both are ready `left` wins.
///
/// ```
/// # use areamy::{error::Error, poll::{Either, race, sleep, future::{Input, Receiver}}};
/// # fn handle(_: Input<u8>) {}
/// # async fn next(input: Receiver<u8>, timeout: std::time::Duration) -> Result<(), Error> {
/// match race(input.recv(), sleep(timeout)).await {
///     Either::Left(item) => handle(item?),
///     Either::Right(slept) => slept?, // nothing came in time
/// }
/// # Ok(())
/// # }
/// ```
pub async fn race<LeftFut: Future, RightFut: Future>(
    left: LeftFut,
    right: RightFut,
) -> Either<LeftFut::Output, RightFut::Output> {
    let mut left = pin!(left);
    let mut right = pin!(right);
    poll_fn(|cx| {
        if let Poll::Ready(value) = left.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(value));
        }
        if let Poll::Ready(value) = right.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(value));
        }
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::rc::Rc;
    use core::cell::Cell;
    use core::pin::Pin;
    use core::task::Context;

    fn poll_once<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
        let waker = core::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        fut.as_mut().poll(&mut cx)
    }

    #[test]
    fn race_resolves_with_first_ready() {
        let mut fut = Box::pin(race(core::future::pending::<usize>(), async { "b" }));
        assert!(matches!(
            poll_once(&mut fut),
            Poll::Ready(Either::Right("b"))
        ));
    }

    #[test]
    fn race_is_left_biased() {
        let mut fut = Box::pin(race(async { 1usize }, async { 2usize }));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Either::Left(1))));
    }

    #[test]
    fn race_pending_until_either_arm() {
        let mut fut = Box::pin(race(
            core::future::pending::<usize>(),
            core::future::pending::<&str>(),
        ));
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
    }

    #[test]
    fn race_drops_the_loser_eagerly() {
        struct DropFlag(Rc<Cell<bool>>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        impl Future for DropFlag {
            type Output = usize;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<usize> {
                Poll::Pending
            }
        }

        let dropped = Rc::new(Cell::new(false));
        let mut fut = Box::pin(race(async { 1usize }, DropFlag(dropped.clone())));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Either::Left(1))));
        // Eager: the completing frame dropped its pinned locals — the
        // loser died at resolution, not at drop of the combinator.
        assert!(dropped.get());
    }
}
