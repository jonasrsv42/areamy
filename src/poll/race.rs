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
pub(crate) mod tests {
    use super::*;
    use crate::wake::mock::counting_waker;
    use alloc::rc::Rc;
    use core::cell::Cell;
    use core::future::pending;
    use core::pin::Pin;
    use core::sync::atomic::Ordering;
    use core::task::{Context, Waker};

    pub(crate) fn poll_with<F: Future>(fut: &mut Pin<Box<F>>, waker: &Waker) -> Poll<F::Output> {
        fut.as_mut().poll(&mut Context::from_waker(waker))
    }

    /// A future that we finish from the outside. It keeps its gate alive, so we can see when it is
    /// dropped.
    pub(crate) struct Gate<T> {
        value: Cell<Option<T>>,
        waker: Cell<Option<Waker>>,
    }

    impl<T> Gate<T> {
        pub(crate) fn new() -> Rc<Self> {
            Rc::new(Self {
                value: Cell::new(None),
                waker: Cell::new(None),
            })
        }

        pub(crate) fn future(self: &Rc<Self>) -> impl Future<Output = T> + use<T> {
            let gate = self.clone();
            poll_fn(move |cx| {
                gate.waker.set(Some(cx.waker().clone()));
                gate.value.take().map_or(Poll::Pending, Poll::Ready)
            })
        }

        pub(crate) fn open(&self, value: T) {
            self.value.set(Some(value));
            if let Some(waker) = self.waker.take() {
                waker.wake();
            }
        }

        pub(crate) fn is_dropped(self: &Rc<Self>) -> bool {
            Rc::strong_count(self) == 1
        }
    }

    #[test]
    fn race_resolves_with_first_ready() {
        let mut fut = Box::pin(race(pending::<usize>(), async { "b" }));
        assert_eq!(
            poll_with(&mut fut, Waker::noop()),
            Poll::Ready(Either::Right("b"))
        );
    }

    #[test]
    fn race_is_left_biased_on_every_poll() {
        for polled_before in [false, true] {
            let (left, right) = (Gate::new(), Gate::new());
            let mut fut = Box::pin(race(left.future(), right.future()));
            if polled_before {
                assert!(poll_with(&mut fut, Waker::noop()).is_pending());
            }
            left.open(1);
            right.open(2);
            assert_eq!(
                poll_with(&mut fut, Waker::noop()),
                Poll::Ready(Either::Left(1)),
                "polled before: {polled_before}"
            );
            // Also when right was never polled.
            assert!(right.is_dropped(), "polled before: {polled_before}");
        }
    }

    #[test]
    fn race_is_woken_by_either_side_and_drops_both_at_once() {
        for expected in [Either::Left(7), Either::Right(7)] {
            let (left, right) = (Gate::new(), Gate::new());
            let (waker, wakes) = counting_waker();
            let mut fut = Box::pin(race(left.future(), right.future()));
            assert!(
                poll_with(&mut fut, &waker.sync).is_pending(),
                "{expected:?}"
            );
            match expected {
                Either::Left(value) => left.open(value),
                Either::Right(value) => right.open(value),
            }
            assert_eq!(wakes.load(Ordering::SeqCst), 1, "{expected:?}");
            assert_eq!(poll_with(&mut fut, &waker.sync), Poll::Ready(expected));
            // `fut` is still here, so it was the race that dropped them.
            assert!(left.is_dropped() && right.is_dropped(), "{expected:?}");
        }
    }
}
