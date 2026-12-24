//! [FutureRoutine] for biunion — wraps a user-provided async fn into a
//! [BiunionRoutine].
//!
//! The async fn receives two [input::Receiver]s (left + right) and one
//! [output::Sender]. Use [race](fn@crate::poll::race) to await either
//! input, or [try_join](fn@crate::poll::try_join) to serve both.
//!
//! A Flush on either side flushes both inputs: each gets an
//! [Input::Flush](crate::poll::future::Input::Flush), and the segment may end only once the
//! routine has read both (anything left unread is a fatal error). With `race`, after one side's
//! Flush, drain the other side up to its Flush before returning; don't `recv` again on a side
//! that read its Flush (it is closed).

use crate::error::Error;
use crate::node::biunion::Inputs;
use crate::node::biunion::poll::factory::{BiunionRoutineFactory, BiunionWakers};
use crate::node::biunion::poll::routine::BiunionRoutine;
use crate::node::{biunion, routine};
use crate::poll::Context;
use crate::poll::future::{input, output};
use core::future::Future;
use core::marker::PhantomData;
use core::num::NonZeroUsize;
use core::pin::Pin;

/// Biunion async routine wrapping a user-provided future factory `F`, which builds one `Fut` per
/// segment.
///
/// The factory receives the left input, the right input, and the output.
pub struct FutureRoutine<LeftType, RightType, OutType, F, Fut> {
    /// Their receivers go to the future only, so a clean segment end reuses the queues.
    input: Inputs<input::Sender<LeftType>, input::Sender<RightType>>,
    output: output::Receiver<OutType>,
    sender: output::Sender<OutType>,
    factory: F,
    /// Boxed per segment: polled through `&mut self`, so it can't be pinned in place.
    future: Option<Pin<Box<Fut>>>,
}

impl<LeftType, RightType, OutType, F, Fut> FutureRoutine<LeftType, RightType, OutType, F, Fut>
where
    F: FnMut(input::Receiver<LeftType>, input::Receiver<RightType>, output::Sender<OutType>) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    /// `bound` caps each input queue and the output queue; `None` is unbounded.
    pub fn new(wakers: BiunionWakers, bound: Option<NonZeroUsize>, factory: F) -> Self {
        // `work` is the context the routine is polled with: the queues' home, whose timer
        // re-polls the routine at a `*_with_timeout` deadline.
        let (left, _) = input::channel(wakers.input.left, wakers.work.clone(), bound);
        let (right, _) = input::channel(wakers.input.right, wakers.work.clone(), bound);
        let (sender, output) = output::channel(wakers.output, wakers.work, bound);
        Self {
            input: Inputs { left, right },
            output,
            sender,
            factory,
            future: None,
        }
    }

    /// Create a [BiunionRoutineFactory] for `thread.biunion()` from an `async fn` or a closure
    /// returning a future, unbounded until [Factory::bounded]. Users don't need to handle wakers.
    ///
    /// ```ignore
    /// let node = thread.biunion(FutureRoutine::factory(|left, right, output| async move {
    ///     try_join(forward(left, &output), forward(right, &output)).await?;
    ///     Ok(())
    /// }));
    /// ```
    pub fn factory(factory: F) -> Factory<LeftType, RightType, OutType, F> {
        Factory {
            factory,
            bound: None,
            types: PhantomData,
        }
    }
}

/// [BiunionRoutineFactory] of a [FutureRoutine]; see [FutureRoutine::factory].
pub struct Factory<LeftType, RightType, OutType, F> {
    factory: F,
    bound: Option<NonZeroUsize>,
    /// `fn` keeps the factory `Send` whatever the queue types.
    types: PhantomData<
        fn(input::Receiver<LeftType>, input::Receiver<RightType>, output::Sender<OutType>),
    >,
}

impl<LeftType, RightType, OutType, F> Factory<LeftType, RightType, OutType, F> {
    /// Caps each input queue and the output queue at `bound`; `None` is unbounded. The routine's
    /// queues, not the node's input edges (those are the node builder's `.bounded`). Close drops
    /// what the queues hold; Flush before closing to deliver it.
    pub fn bounded(mut self, bound: impl Into<Option<NonZeroUsize>>) -> Self {
        self.bound = bound.into();
        self
    }
}

impl<'params, LeftType, RightType, OutType, F, Fut> BiunionRoutineFactory<'params>
    for Factory<LeftType, RightType, OutType, F>
where
    LeftType: 'params,
    RightType: 'params,
    OutType: 'params,
    F: FnMut(input::Receiver<LeftType>, input::Receiver<RightType>, output::Sender<OutType>) -> Fut
        + Send
        + 'params,
    Fut: Future<Output = Result<(), Error>> + 'params,
{
    type Routine = FutureRoutine<LeftType, RightType, OutType, F, Fut>;

    fn create(self, wakers: BiunionWakers) -> Self::Routine {
        FutureRoutine::new(wakers, self.bound, self.factory)
    }
}

impl<LeftType, RightType, OutType, F, Fut> routine::TrySend<LeftType, biunion::Left>
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
{
    fn try_send(&mut self, message: LeftType) -> Result<routine::Accept<LeftType>, Error> {
        self.input.left.try_send(message)
    }
}

impl<LeftType, RightType, OutType, F, Fut> routine::TrySend<RightType, biunion::Right>
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
{
    fn try_send(&mut self, message: RightType) -> Result<routine::Accept<RightType>, Error> {
        self.input.right.try_send(message)
    }
}

impl<LeftType, RightType, OutType, F, Fut> routine::Next<OutType>
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
{
    fn next(&mut self) -> Result<Option<OutType>, Error> {
        self.output.pop()
    }
}

impl<LeftType, RightType, OutType, F, Fut> routine::Flush
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
{
    fn flush(&mut self) -> Result<(), Error> {
        self.input.left.flush()?;
        self.input.right.flush()
    }
}

impl<LeftType, RightType, OutType, F, Fut> routine::Poll
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
where
    F: FnMut(input::Receiver<LeftType>, input::Receiver<RightType>, output::Sender<OutType>) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
    fn poll(&mut self, cx: &mut Context) -> Result<core::task::Poll<()>, Error> {
        let future = self.future.get_or_insert_with(|| {
            Box::pin((self.factory)(
                self.input.left.receiver(),
                self.input.right.receiver(),
                self.sender.clone(),
            ))
        });

        let mut std_cx = core::task::Context::from_waker(&cx.wake.sync);
        match future.as_mut().poll(&mut std_cx) {
            core::task::Poll::Ready(result) => {
                result?;
                self.future = None;
                // Before Input next sends: it resumes as soon as the node is back to Running.
                self.input.left.renew()?;
                self.input.right.renew()?;
                Ok(core::task::Poll::Ready(()))
            }
            core::task::Poll::Pending => Ok(core::task::Poll::Pending),
        }
    }
}

impl<LeftType, RightType, OutType, F, Fut> BiunionRoutine<LeftType, RightType, OutType>
    for FutureRoutine<LeftType, RightType, OutType, F, Fut>
where
    F: FnMut(input::Receiver<LeftType>, input::Receiver<RightType>, output::Sender<OutType>) -> Fut,
    Fut: Future<Output = Result<(), Error>>,
{
}

#[cfg(test)]
mod tests {
    //! End-to-end checks of the biunion `FutureRoutine`: a body borrowing from the surrounding
    //! scope, and the `race` pattern the module doc names.

    use super::*;
    use crate::edge::sync::Receiver;
    use crate::poll;
    use crate::poll::future::Input;
    use crate::poll::{Either, race, try_join};
    use crate::tests::support::{DEADLINE, deadline};
    use crate::thread::ThreadBundle;
    use crate::{At, Closeable, Message, Pushable, Pushes, Trackable, Writes, biunion as biu};

    crate::thread_id!(BiunionFutureThread);

    #[test]
    fn future_routine_can_borrow_from_scope() {
        let _deadline = deadline(DEADLINE);
        let bias: usize = 5;
        let bias_ref: &usize = &bias;

        let mut thread = poll::Thread::<BiunionFutureThread>::new();
        let mut node = thread
            .biunion(FutureRoutine::factory(
                move |left: input::Receiver<usize>,
                      right: input::Receiver<usize>,
                      output: output::Sender<usize>| {
                    let left_out = output.clone();
                    let right_out = output;
                    let left_fut = async move {
                        while let Input::Data(n) = left.recv().await? {
                            left_out.send(n + *bias_ref).await?;
                        }
                        Ok::<_, Error>(())
                    };
                    let right_fut = async move {
                        while let Input::Data(n) = right.recv().await? {
                            right_out.send(n * *bias_ref).await?;
                        }
                        Ok::<_, Error>(())
                    };
                    Box::pin(async move {
                        try_join(left_fut, right_fut).await?;
                        Ok(())
                    })
                },
            ))
            .at::<biu::Left>()
            .input()
            .at::<biu::Right>()
            .input()
            .output();

        let mut left_input = node.at_ref::<biu::Left>().writer().unwrap();
        let mut right_input = node.at_ref::<biu::Right>().writer().unwrap();
        let output = Receiver::new();
        node.pushes(&output).unwrap();

        thread.add(node);

        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);

            left_input.push(Message::Data(3)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(8)); // 3 + 5

            right_input.push(Message::Data(4)).unwrap();
            assert_eq!(output.read_front().unwrap(), Message::Data(20)); // 4 * 5

            // Close one side: the biunion poll node's drain takes the
            // fast-close path — skip flush, skip routine.poll, drain
            // buffered output, close downstream, wake the other input
            // so it returns Closed, exit. The routine future is dropped
            // mid-await (`recv` is cancellation-safe).
            //
            // Not a Flush per side: one Flush message flushes BOTH queues,
            // so a second would only end a second, empty segment.
            left_input.close().unwrap();
            right_input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });

        let _ = bias;
    }

    /// A routine racing both inputs: after one side's Flush it drains the other to its Flush,
    /// as the contract asks, so each segment ends clean and the next starts fresh.
    #[test]
    fn a_racing_routine_drains_the_other_side_to_its_flush() {
        let _deadline = deadline(DEADLINE);
        let mut thread = poll::Thread::<BiunionFutureThread>::new();
        let mut node = thread
            .biunion(FutureRoutine::factory(
                |left: input::Receiver<usize>,
                 right: input::Receiver<usize>,
                 output: output::Sender<usize>| {
                    Box::pin(async move {
                        let other = loop {
                            match race(left.recv(), right.recv()).await {
                                Either::Left(item) => match item? {
                                    Input::Data(value) => output.send(value).await?,
                                    Input::Flush => break &right,
                                },
                                Either::Right(item) => match item? {
                                    Input::Data(value) => output.send(value).await?,
                                    Input::Flush => break &left,
                                },
                            }
                        };
                        while let Input::Data(value) = other.recv().await? {
                            output.send(value).await?;
                        }
                        Ok(())
                    })
                },
            ))
            .at::<biu::Left>()
            .input()
            .at::<biu::Right>()
            .input()
            .output();

        let mut left_input = node.at_ref::<biu::Left>().writer().unwrap();
        let mut right_input = node.at_ref::<biu::Right>().writer().unwrap();
        let output = Receiver::new();
        node.pushes(&output).unwrap();
        thread.add(node);
        let mut bundle = ThreadBundle::new();
        bundle.add(thread);

        std::thread::scope(|s| {
            let handle = bundle.start(s);
            for segment in 0..2 {
                left_input.push(Message::Data(segment)).unwrap();
                left_input
                    .push(Message::Flush(Trackable::new("f")))
                    .unwrap();
                assert_eq!(output.read_front().unwrap(), Message::Data(segment));
                assert_eq!(
                    output.read_front().unwrap(),
                    Message::Flush(Trackable::new("f"))
                );
            }
            left_input.close().unwrap();
            right_input.close().unwrap();
            assert!(handle.join().errors().is_empty());
        });
    }
}
