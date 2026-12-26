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
    use crate::poll::race::tests::{Gate, poll_with};
    use crate::wake::mock::counting_waker;
    use core::sync::atomic::Ordering;

    type Side = Result<usize, &'static str>;

    /// Joins two sides that finish as `rounds` says, the ones in a round right before that poll. It
    /// has to wait until the last round, be woken for each, and then drop both sides at once.
    fn joined(rounds: &[[Option<Side>; 2]]) -> Result<(usize, usize), &'static str> {
        let sides = [Gate::new(), Gate::new()];
        let (waker, wakes) = counting_waker();
        let mut fut = Box::pin(try_join(sides[0].future(), sides[1].future()));
        let mut expected_wakes = 0;
        for (round, finished) in rounds.iter().enumerate() {
            for (side, value) in sides.iter().zip(finished) {
                if let Some(value) = *value {
                    side.open(value);
                    // Before the first poll there is nobody to wake.
                    expected_wakes += usize::from(round > 0);
                }
            }
            assert_eq!(wakes.load(Ordering::SeqCst), expected_wakes, "{rounds:?}");
            if let Poll::Ready(result) = poll_with(&mut fut, &waker.sync) {
                assert_eq!(round + 1, rounds.len(), "too early: {rounds:?}");
                assert!(sides.iter().all(|side| side.is_dropped()), "{rounds:?}");
                return result;
            }
        }
        panic!("still pending: {rounds:?}");
    }

    #[test]
    fn waits_for_both_values_whichever_comes_last() {
        let (left, right) = (Some(Ok(1)), Some(Ok(2)));
        for rounds in [
            &[[left, right]] as &[_],
            &[[None, None], [left, right]],
            &[[left, None], [None, right]],
            &[[None, right], [left, None]],
            &[[None, None], [left, None], [None, None], [None, right]],
            &[[None, None], [None, right], [None, None], [left, None]],
        ] {
            assert_eq!(joined(rounds), Ok((1, 2)), "{rounds:?}");
        }
    }

    #[test]
    fn the_first_error_wins_whichever_side_it_is_on() {
        let (value, error) = (Some(Ok(1)), Some(Err("first")));
        for rounds in [
            &[[error, None]] as &[_],
            &[[None, error]],
            &[[value, error]],
            &[[value, None], [None, error]],
            &[[None, value], [error, None]],
            // Both at once: left is polled first.
            &[[error, Some(Err("second"))]],
        ] {
            assert_eq!(joined(rounds), Err("first"), "{rounds:?}");
        }
    }

    #[test]
    fn nesting_gives_n_arity() {
        let last = Gate::new();
        let mut fut = Box::pin(try_join(
            async { Ok::<_, ()>(1usize) },
            try_join(last.future(), async { Ok(3.0f32) }),
        ));
        let waker = counting_waker().0.sync;
        assert!(poll_with(&mut fut, &waker).is_pending());
        last.open(Ok("mid"));
        assert_eq!(
            poll_with(&mut fut, &waker),
            Poll::Ready(Ok((1, ("mid", 3.0))))
        );
    }
}
