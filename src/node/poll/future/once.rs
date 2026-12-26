//! A [FutureRoutine](crate::poll::FutureRoutine) that runs a single future. Use it when the future
//! needs to own something there is only one of, like a connection:
//!
//! ```
//! # use areamy::poll::future::{Receiver, Sender, once};
//! # let connection = String::new();
//! let routine = once::factory(move |input: Receiver<u8>, output: Sender<u8>| async move {
//!     let connection = connection; // moved in, we only run once
//!     // ...
//! #   Ok::<(), areamy::Error>(())
//! });
//! ```
//!
//! It ends at the first Flush. Data or another Flush after that is an [Exhausted] error, since
//! nobody would read it.
//!
//! The closure is called when the routine is first polled. If the node closes before that it never
//! runs, and what it captured is dropped.

use crate::node::poll::future::{Factory, Futures, Receivers, Senders};
use alloc::fmt;

/// Input arrived after a [once](self) routine had finished. You can tell it from other errors with
/// `error.is::<Exhausted>()`.
#[derive(Debug)]
pub struct Exhausted;

impl fmt::Display for Exhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "a `once` routine received more input after the Flush that ended it"
        )
    }
}

impl core::error::Error for Exhausted {}

/// Makes one future and no next one, since an [FnOnce] can only be called once.
pub struct Once<F>(F);

impl<InputType, OutputType, F, Fut> Futures<InputType, OutputType, Fut> for Once<F>
where
    F: FnOnce(InputType, OutputType) -> Fut,
{
    fn next(self, input: InputType, output: OutputType) -> (Fut, Option<Self>) {
        (self.0(input, output), None)
    }
}

/// Makes a routine that runs `factory` a single time, see the [module docs](self).
pub fn factory<InputType, OutputType, F, Fut>(
    factory: F,
) -> Factory<InputType, OutputType, Once<F>, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: FnOnce(InputType, OutputType) -> Fut,
{
    Factory::new(Once(factory))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::error::ErrorKind;
    use crate::fatal;
    use crate::node::line::poll::routine::LineRoutine;
    use crate::node::line::poll::routine::tests::noop_line_wakers;
    use crate::node::poll::RoutineFactory;
    use crate::node::routine::{Accept, Flush, Next, Poll, TrySend};
    use crate::poll::context::mock::noop_context;
    use crate::poll::future::{Input, Receiver, Sender};

    fn once<F, Fut>(factory: F) -> impl LineRoutine<usize, usize>
    where
        F: FnOnce(Receiver<usize>, Sender<usize>) -> Fut + Send + 'static,
        Fut: Future<Output = Result<(), Error>> + 'static,
    {
        super::factory(factory).create(noop_line_wakers())
    }

    /// Echoes every value; returns at Flush.
    fn echo() -> impl LineRoutine<usize, usize> {
        once(|input: Receiver<usize>, output: Sender<usize>| async move {
            while let Input::Data(value) = input.recv().await? {
                output.send(value).await?;
            }
            Ok(())
        })
    }

    /// Returns at once, reading nothing. Boxed by hand: still just a future.
    fn returns_at_once() -> impl LineRoutine<usize, usize> {
        once(|_: Receiver<usize>, _: Sender<usize>| Box::pin(async { Ok(()) }))
    }

    fn poll(routine: &mut impl Poll) -> Result<core::task::Poll<()>, Error> {
        Poll::poll(routine, &mut noop_context())
    }

    fn is_exhausted(result: Result<impl fmt::Debug, Error>) -> bool {
        matches!(result, Err(e) if e.is::<Exhausted>())
    }

    fn is_fatal(result: Result<core::task::Poll<()>, Error>) -> bool {
        matches!(
            result,
            Err(Error {
                kind: ErrorKind::Fatal(_),
                ..
            })
        )
    }

    #[test]
    fn the_segment_ends_at_flush_and_its_output_stays_readable() {
        let mut routine = echo();
        assert_eq!(routine.try_send(1).unwrap(), Accept::Accepted);
        routine.flush().unwrap();
        assert!(poll(&mut routine).unwrap().is_ready());
        assert_eq!(routine.next().unwrap(), Some(1));
        assert_eq!(routine.next().unwrap(), None);
    }

    #[test]
    fn spent_it_idles() {
        let mut routine = echo();
        routine.flush().unwrap();
        assert!(poll(&mut routine).unwrap().is_ready());
        // Ready again would be fatal in Running: no flush is pending.
        assert!(poll(&mut routine).unwrap().is_pending());
        assert!(poll(&mut routine).unwrap().is_pending());
    }

    #[test]
    fn spent_it_refuses_data_as_exhausted() {
        let mut routine = echo();
        routine.flush().unwrap();
        assert!(poll(&mut routine).unwrap().is_ready());
        assert!(is_exhausted(routine.try_send(2)));
    }

    #[test]
    fn spent_it_refuses_a_flush_as_exhausted() {
        let mut routine = echo();
        routine.flush().unwrap();
        assert!(poll(&mut routine).unwrap().is_ready());
        assert!(is_exhausted(routine.flush()));
    }

    /// It runs at the first poll, so a node that closes before drops it unrun.
    #[test]
    fn input_before_the_first_poll_does_not_run_the_closure() {
        let mut routine =
            once(|_, _| -> core::future::Ready<_> { panic!("ran before the first poll") });
        assert_eq!(routine.try_send(1).unwrap(), Accept::Accepted);
        routine.flush().unwrap();
    }

    #[test]
    fn returning_before_the_flush_is_fatal() {
        let mut routine = returns_at_once();
        assert!(is_fatal(poll(&mut routine)));
    }

    #[test]
    fn returning_with_input_unread_is_fatal() {
        let mut routine = returns_at_once();
        assert_eq!(routine.try_send(1).unwrap(), Accept::Accepted);
        routine.flush().unwrap();
        assert!(is_fatal(poll(&mut routine)));
    }

    #[test]
    fn the_futures_error_comes_back_unchanged() {
        let mut routine = once(|_input, _output| async { Err(fatal!("boom")) });
        match poll(&mut routine) {
            Err(Error {
                kind: ErrorKind::Fatal(message),
                ..
            }) => assert_eq!(message, "boom"),
            other => panic!("expected the future's error, got {other:?}"),
        }
    }
}
