use core::future::{Future, poll_fn};
use core::mem;
use core::pin::pin;
use core::task::Poll;

/// The value that came first, kept until the other one is there too.
enum Partial<LeftValue, RightValue> {
    Neither,
    Left(LeftValue),
    Right(RightValue),
}

/// Run two futures at once and wait for both values. The first error wins and drops the other
/// future. For more than two we can nest, as in `try_join(a, try_join(b, c))`.
pub async fn try_join<LeftValue, RightValue, ErrorType>(
    left: impl Future<Output = Result<LeftValue, ErrorType>>,
    right: impl Future<Output = Result<RightValue, ErrorType>>,
) -> Result<(LeftValue, RightValue), ErrorType> {
    let mut left = pin!(left);
    let mut right = pin!(right);
    let mut partial = Partial::Neither;
    poll_fn(|cx| {
        partial = match mem::replace(&mut partial, Partial::Neither) {
            Partial::Neither => match left.as_mut().poll(cx) {
                Poll::Ready(Ok(left_value)) => match right.as_mut().poll(cx) {
                    Poll::Ready(Ok(right_value)) => {
                        return Poll::Ready(Ok((left_value, right_value)));
                    }
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => Partial::Left(left_value),
                },
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => match right.as_mut().poll(cx) {
                    Poll::Ready(Ok(right_value)) => Partial::Right(right_value),
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Pending => Partial::Neither,
                },
            },
            Partial::Left(left_value) => match right.as_mut().poll(cx) {
                Poll::Ready(Ok(right_value)) => {
                    return Poll::Ready(Ok((left_value, right_value)));
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => Partial::Left(left_value),
            },
            Partial::Right(right_value) => match left.as_mut().poll(cx) {
                Poll::Ready(Ok(left_value)) => {
                    return Poll::Ready(Ok((left_value, right_value)));
                }
                Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                Poll::Pending => Partial::Right(right_value),
            },
        };
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use core::pin::Pin;
    use core::task::Context;

    fn poll_once<F: Future>(fut: &mut Pin<Box<F>>) -> Poll<F::Output> {
        let waker = core::task::Waker::noop();
        let mut cx = Context::from_waker(waker);
        fut.as_mut().poll(&mut cx)
    }

    /// Pending once, then ready with the value.
    struct Staged<T> {
        value: Option<T>,
        polled: bool,
    }

    impl<T: Unpin> Future for Staged<T> {
        type Output = Result<T, Error>;
        fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            if self.polled {
                match self.value.take() {
                    Some(value) => Poll::Ready(Ok(value)),
                    None => Poll::Pending,
                }
            } else {
                self.polled = true;
                Poll::Pending
            }
        }
    }

    #[test]
    fn returns_heterogeneous_values() {
        let mut fut = Box::pin(try_join(async { Ok::<_, Error>(7usize) }, async {
            Ok::<_, Error>("s")
        }));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Ok((7, "s")))));
    }

    #[test]
    fn waits_for_slowest_arm() {
        let mut fut = Box::pin(try_join(
            Staged {
                value: Some(1usize),
                polled: false,
            },
            async { Ok::<_, Error>(2usize) },
        ));
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Ok((1, 2)))));
    }

    #[test]
    fn first_error_wins() {
        let mut fut = Box::pin(try_join(
            async { Err::<usize, _>(crate::fatal!("boom")) },
            core::future::pending::<Result<usize, Error>>(),
        ));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Err(_))));
    }

    #[test]
    fn error_drops_the_other_arm_eagerly() {
        use alloc::rc::Rc;
        use core::cell::Cell;

        struct DropFlag(Rc<Cell<bool>>);
        impl Drop for DropFlag {
            fn drop(&mut self) {
                self.0.set(true);
            }
        }
        impl Future for DropFlag {
            type Output = Result<usize, Error>;
            fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
                Poll::Pending
            }
        }

        let dropped = Rc::new(Cell::new(false));
        let mut fut = Box::pin(try_join(
            async { Err::<usize, _>(crate::fatal!("boom")) },
            DropFlag(dropped.clone()),
        ));
        assert!(matches!(poll_once(&mut fut), Poll::Ready(Err(_))));
        // Eager: the completing frame dropped its pinned locals — the
        // loser died on error resolution, not on drop of the
        // combinator.
        assert!(dropped.get());
    }

    #[test]
    fn nesting_gives_n_arity() {
        let mut fut = Box::pin(try_join(
            async { Ok::<_, Error>(1usize) },
            try_join(
                Staged {
                    value: Some("mid"),
                    polled: false,
                },
                async { Ok::<_, Error>(3.0f32) },
            ),
        ));
        assert!(matches!(poll_once(&mut fut), Poll::Pending));
        assert!(matches!(
            poll_once(&mut fut),
            Poll::Ready(Ok((1, ("mid", x)))) if x == 3.0
        ));
    }
}
