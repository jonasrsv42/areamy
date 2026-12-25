use super::{Factory, Futures, Receivers, Senders, once};
use crate::any_err;
use crate::error::{AnyErr, Error};
use crate::graph::Multiplicity;
use crate::node::routine;
use crate::poll::Context;
use core::future::Future;
use core::pin::Pin;

/// The routine of an async fn from a node's [Receivers] to its [Senders].
///
/// The future runs one segment. A Flush of the node gives every receiver an
/// [Input::Flush](crate::poll::future::Input::Flush); the future returns `Ok(())` once it has read them all
/// (anything left unread is a fatal error), the node forwards the Flush, and the next segment has a
/// new future with fresh queues.
pub struct FutureRoutine<InputType: Receivers, OutputType: Senders, F, Fut> {
    /// Its receivers go to the future only, so a clean segment end reuses the queues.
    pub(super) input: InputType::Senders,
    pub(super) output: OutputType::Receivers,
    pub(super) factory: F,
    /// Boxed per segment: polled through `&mut self`, so it can't be pinned in place.
    pub(super) future: Option<Pin<Box<Fut>>>,
}

impl<InputType, OutputType, F, Fut> FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
{
    fn refuse_if_spent(&self) -> Result<(), Error> {
        match self.future.is_none() && self.factory.spent() {
            true => Err(any_err!(Box::new(once::Exhausted) as Box<dyn AnyErr>)),
            false => Ok(()),
        }
    }
}

impl<InputType, OutputType, F, Fut> FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: FnMut(InputType, OutputType) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    /// The [Factory] of an `async fn`, or of a closure returning a future, to set its options.
    /// Without any, a node takes the async fn itself.
    pub fn factory(factory: F) -> Factory<InputType, OutputType, F, Fut> {
        Factory::new(factory)
    }
}

impl<InputType, OutputType, F, Fut, InType, MultiplicityType>
    routine::TrySend<InType, MultiplicityType> for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers<Senders: routine::TrySend<InType, MultiplicityType>>,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
    MultiplicityType: Multiplicity,
{
    fn try_send(&mut self, message: InType) -> Result<routine::Accept<InType>, Error> {
        // Checked here, not at the next poll: the queue would take it and nobody reads it.
        self.refuse_if_spent()?;
        self.input.try_send(message)
    }
}

impl<InputType, OutputType, F, Fut, OutType, MultiplicityType>
    routine::Next<OutType, MultiplicityType> for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders<Receivers: routine::Next<OutType, MultiplicityType>>,
    MultiplicityType: Multiplicity,
{
    fn next(&mut self) -> Result<Option<OutType>, Error> {
        self.output.next()
    }
}

impl<InputType, OutputType, F, Fut> routine::Flush for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
{
    fn flush(&mut self) -> Result<(), Error> {
        // Must error: the node would enter Flushing with no future to finish it, and hang.
        self.refuse_if_spent()?;
        InputType::flush(&self.input)
    }
}

impl<InputType, OutputType, F, Fut> routine::Poll for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
    F: Futures<InputType, OutputType, Fut>,
    Fut: Future<Output = Result<(), Error>>,
{
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        if self.future.is_none() {
            let input = InputType::receivers(&self.input);
            let output = OutputType::senders(&self.output);
            self.future = self.factory.next(input, output).map(Box::pin);
        }
        // Spent: nothing to drive. Never Flushing here, as `flush` refuses first.
        let Some(future) = self.future.as_mut() else {
            return Ok(core::task::Poll::Pending);
        };

        let mut std_cx = core::task::Context::from_waker(&cx.wake.sync);
        match future.as_mut().poll(&mut std_cx) {
            core::task::Poll::Ready(result) => {
                self.future = None;
                result?;
                // Before Input next sends: it resumes as soon as the node is back to Running.
                InputType::renew(&mut self.input)?;
                Ok(core::task::Poll::Ready(()))
            }
            core::task::Poll::Pending => Ok(core::task::Poll::Pending),
        }
    }
}
