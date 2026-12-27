//! Lets an `async fn` take both inputs of a biunion as one [Inputs]. Use
//! [race](fn@crate::poll::race) to wait for either, or [try_join](fn@crate::poll::try_join) to
//! serve both.
//!
//! A Flush on either side reaches both receivers, and both have to read it before the function
//! returns. So with `race`, once one side has read its Flush keep reading only the other until it
//! has too. Reading the flushed one again returns `Closed`, and passing that on is a fatal error.

use crate::error::Error;
use crate::node::biunion::{self, Inputs};
use crate::node::poll::future::Receivers;
use crate::node::routine;
use crate::poll::Context;
use crate::poll::future::input;
use core::num::NonZeroUsize;

impl<Left: Receivers, Right: Receivers> Receivers for Inputs<Left, Right> {
    type Wakers = Inputs<Left::Wakers, Right::Wakers>;
    type Senders = Inputs<Left::Senders, Right::Senders>;

    fn channel(wakers: Self::Wakers, home: Context, bound: Option<NonZeroUsize>) -> Self::Senders {
        Inputs {
            left: Left::channel(wakers.left, home.clone(), bound),
            right: Right::channel(wakers.right, home, bound),
        }
    }

    fn receivers(senders: &Self::Senders) -> Self {
        Inputs {
            left: Left::receivers(&senders.left),
            right: Right::receivers(&senders.right),
        }
    }

    fn flush(senders: &Self::Senders) -> Result<(), Error> {
        Left::flush(&senders.left)?;
        Right::flush(&senders.right)
    }

    fn renew(senders: &mut Self::Senders) -> Result<(), Error> {
        Left::renew(&mut senders.left)?;
        Right::renew(&mut senders.right)
    }
}

impl<LeftType, Right> routine::TrySend<LeftType, biunion::Left>
    for Inputs<input::Sender<LeftType>, Right>
{
    fn try_send(&mut self, message: LeftType) -> Result<routine::Accept<LeftType>, Error> {
        self.left.try_send(message)
    }
}

impl<Left, RightType> routine::TrySend<RightType, biunion::Right>
    for Inputs<Left, input::Sender<RightType>>
{
    fn try_send(&mut self, message: RightType) -> Result<routine::Accept<RightType>, Error> {
        self.right.try_send(message)
    }
}

#[cfg(test)]
mod tests {
    //! The `race` pattern the module doc names, end to end.

    use super::*;
    use crate::poll;
    use crate::poll::future::{Input, Receiver, Sender};
    use crate::poll::{Either, race};
    use crate::tests::support::ends;
    use crate::thread::ThreadBundle;
    use crate::{
        At, Closeable, Message, Pushable, Pushes, Trackable, Writes, biunion as biu, sync,
    };

    crate::thread_id!(BiunionFutureThread);

    /// A routine racing both inputs: after one side's Flush it drains the other to its Flush,
    /// as the contract asks, so each segment ends clean and the next starts fresh.
    #[test]
    fn a_racing_routine_drains_the_other_side_to_its_flush() {
        ends(|| {
            let mut thread = poll::Thread::<BiunionFutureThread>::new();
            let mut node = thread
                .biunion(
                    |Inputs { left, right }: Inputs<Receiver<_>>, output: Sender<_>| async move {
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
                    },
                )
                .at(biu::Left)
                .input()
                .at(biu::Right)
                .input()
                .output();

            let mut left_input = node.at_ref(biu::Left).writer().unwrap();
            let mut right_input = node.at_ref(biu::Right).writer().unwrap();
            let output = sync::Receiver::new();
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
        })
    }
}
