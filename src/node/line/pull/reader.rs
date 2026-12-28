use crate::error::Error;
use crate::pull::Pullable;

/// [`read_until`] will [Pullable::pull] until it receives `condition`, and return everything that
/// came before it.
pub fn read_until<MessageType: PartialEq>(
    pullable: &mut impl Pullable<Message = MessageType>,
    condition: MessageType,
) -> Result<Vec<MessageType>, Error> {
    let mut messages = Vec::new();
    loop {
        let message = pullable.pull()?;

        if message == condition {
            return Ok(messages);
        }

        messages.push(message)
    }
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::tests::support::ends;
    use crate::work::Writer;
    use crate::writer::pull::WriterBuffer;
    use crate::{DefaultThread, Message, Pushable};
    use crate::{Next, Send};
    use alloc::collections::VecDeque;

    pub struct Identity {
        output: VecDeque<usize>,
    }

    impl Identity {
        pub fn new() -> Self {
            Self {
                output: VecDeque::new(),
            }
        }
    }

    impl Send<usize> for Identity {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.output.push_back(message);
            Ok(())
        }
    }

    impl Next<usize> for Identity {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.output.pop_front())
        }
    }

    impl crate::Flush for Identity {
        fn flush(&mut self) -> Result<(), Error> {
            Ok(())
        }
    }

    impl crate::LineRoutine<usize, usize> for Identity {}

    #[test]
    fn line_nosync_readers_basic() {
        ends(|| {
            let buffer = WriterBuffer::<Message<usize, usize>, DefaultThread>::new();
            let mut writer = Writer::of(&buffer).unwrap();

            let mut line = buffer.then(Identity::new());

            writer.push(Message::Data(1)).unwrap();
            writer.push(Message::Data(2)).unwrap();
            writer.push(Message::Data(3)).unwrap();
            writer.push(Message::Data(4)).unwrap();
            writer.push(Message::Marker(0)).unwrap();
            writer.push(Message::Data(5)).unwrap();
            writer.push(Message::Data(6)).unwrap();
            writer.push(Message::Marker(0)).unwrap();

            assert_eq!(
                read_until(&mut line, Message::Marker(0)).unwrap(),
                vec![
                    Message::Data(1),
                    Message::Data(2),
                    Message::Data(3),
                    Message::Data(4)
                ]
            );

            assert_eq!(
                read_until(&mut line, Message::Marker(0)).unwrap(),
                vec![Message::Data(5), Message::Data(6),]
            );
        });
    }
}
