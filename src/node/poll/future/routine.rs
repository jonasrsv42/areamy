use super::{Factory, Futures, Receivers, Senders, once};
use crate::any_err;
use crate::error::{AnyErr, Error};
use crate::graph::Multiplicity;
use crate::node::routine;
use crate::poll::Context;
use core::future::Future;
use core::pin::Pin;

/// Runs an `async fn` as a routine. Each call handles the input up to the next Flush and then
/// returns, and for what comes after the function is called again.
///
/// ```
/// # use areamy::{Error, poll::future::{Input, Receiver, Sender}};
/// async fn double(input: Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
///     while let Input::Data(value) = input.recv().await? {
///         output.send(value * 2).await?;
///     }
///     Ok(()) // flushed
/// }
/// ```
///
/// Returning before every input has read its Flush is a fatal error.
pub struct FutureRoutine<InputType: Receivers, OutputType: Senders, F, Fut> {
    /// Only the senders. The queues can be reused once the receivers of the last future are gone,
    /// so we must not hold on to any here.
    pub(super) input: InputType::Senders,
    pub(super) output: OutputType::Receivers,
    /// Makes the next `future`. `None` when there won't be another one.
    pub(super) futures: Option<F>,
    /// Boxed, since we poll it through `&mut self` and can't pin it in place.
    pub(super) future: Option<Pin<Box<Fut>>>,
}

impl<InputType, OutputType, F, Fut> FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers,
    OutputType: Senders,
{
    /// An error if there is no future left to read the input. Otherwise data would stay in the
    /// queue unread, and a Flush would leave the node waiting for good.
    fn refuse_if_exhausted(&self) -> Result<(), Error> {
        match (&self.futures, &self.future) {
            (None, None) => Err(any_err!(Box::new(once::Exhausted) as Box<dyn AnyErr>)),
            _ => Ok(()),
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
    /// For when you want to set options, as in `FutureRoutine::factory(run).bounded(bound)`.
    /// Otherwise pass `run` to the node as it is.
    pub fn factory(factory: F) -> Factory<InputType, OutputType, F, Fut> {
        Factory::new(factory)
    }
}

impl<InputType, OutputType, F, Fut, InType, MultiplicityType>
    routine::TrySend<InType, MultiplicityType> for FutureRoutine<InputType, OutputType, F, Fut>
where
    InputType: Receivers<Senders: routine::TrySend<InType, MultiplicityType>>,
    OutputType: Senders,
    MultiplicityType: Multiplicity,
{
    fn try_send(&mut self, message: InType) -> Result<routine::Accept<InType>, Error> {
        self.refuse_if_exhausted()?;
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
{
    fn flush(&mut self) -> Result<(), Error> {
        self.refuse_if_exhausted()?;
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
        if self.future.is_none()
            && let Some(futures) = self.futures.take()
        {
            let input = InputType::receivers(&self.input);
            let output = OutputType::senders(&self.output);
            let (future, rest) = futures.next(input, output);
            self.future = Some(Box::pin(future));
            self.futures = rest;
        }
        // No future left to poll. We are not in the middle of a flush here, since `flush` would
        // have refused it.
        let Some(future) = self.future.as_mut() else {
            return Ok(core::task::Poll::Pending);
        };

        let mut std_cx = core::task::Context::from_waker(&cx.wake.sync);
        match future.as_mut().poll(&mut std_cx) {
            core::task::Poll::Ready(result) => {
                self.future = None;
                result?;
                // Do this before Input sends again, which it can as soon as the node is back to
                // Running.
                InputType::renew(&mut self.input)?;
                Ok(core::task::Poll::Ready(()))
            }
            core::task::Poll::Pending => Ok(core::task::Poll::Pending),
        }
    }
}
