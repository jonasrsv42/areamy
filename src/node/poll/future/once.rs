//! A [FutureRoutine](crate::poll::FutureRoutine) whose one future runs exactly one segment, so the
//! closure is [FnOnce] and may move its captures into the future (a connection, a lease). Made by
//! [factory]. The closure runs at the routine's first poll; a node that closes before drops it.
//!
//! The segment ends like any segment: the future reads [Input::Flush](crate::poll::future::Input::Flush)
//! and returns. The routine is then spent: the Flush is forwarded and it idles until close.
//! Any later data or Flush is a wiring bug, raised as [Exhausted] so callers can match it with
//! [Error::is](crate::Error::is).

use crate::node::poll::future::{Factory, Receivers, Segments, Senders};
use alloc::fmt;

/// A spent once routine was handed data or a Flush.
#[derive(Debug)]
pub struct Exhausted;

impl fmt::Display for Exhausted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "once future routine received input after its segment ended"
        )
    }
}

impl core::error::Error for Exhausted {}

/// An [FnOnce] that makes a routine's one future.
pub struct Once<F>(Option<F>);

impl<InputType, OutputType, F, Fut> Segments<InputType, OutputType, Fut> for Once<F>
where
    F: FnOnce(InputType, OutputType) -> Fut,
{
    fn next(&mut self, input: InputType, output: OutputType) -> Option<Fut> {
        self.0.take().map(|factory| factory(input, output))
    }

    fn spent(&self) -> bool {
        self.0.is_none()
    }
}

/// Create a [RoutineFactory](crate::poll::RoutineFactory) from an `async fn` or a closure returning
/// a future, unbounded until [Factory::bounded].
///
/// ```
/// use areamy::poll::future::{Input, Receiver, Sender, once};
///
/// let lease = String::new();
/// let routine = once::factory(
///     move |input: Receiver<usize>, output: Sender<String>| async move {
///         while let Input::Data(_) = input.recv().await? {}
///         output.send(lease).await
///     },
/// );
/// ```
pub fn factory<InputType, OutputType, F, Fut>(
    factory: F,
) -> Factory<InputType, OutputType, Once<F>, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: FnOnce(InputType, OutputType) -> Fut,
{
    Factory::new(Once(Some(factory)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::error::Error;
    use crate::error::ErrorKind;
    use crate::fatal;
    use crate::node::line::poll::routine::LineRoutine;
    use crate::node::line::poll::routine::tests::noop_line_wakers;
    use crate::node::poll::factory::RoutineFactory;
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
