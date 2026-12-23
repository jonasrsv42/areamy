use crate::error::Error;
use crate::pull::Pullable;

impl<PullableType: Pullable + ?Sized> Pullable for Box<PullableType> {
    type Message = PullableType::Message;

    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.as_mut().pull()
    }
}

#[cfg(test)]
mod tests {
    use crate::Trackable;
    use crate::node::line::routine::tests::MockLine;
    use crate::thread::Threaded;
    use crate::{Connection, DefaultThread, Message, Pullable, error::Error};

    struct Root {
        value: usize,
    }

    impl Connection for Root {}

    impl Threaded for Root {
        type ThreadId = DefaultThread;
    }

    impl Pullable for Root {
        type Message = Message<usize, Trackable<&'static str>>;

        fn pull(&mut self) -> Result<Self::Message, Error> {
            self.value += 1;
            Ok(Message::Data(self.value))
        }
    }

    #[test]
    fn pullable_can_pull() {
        let mut pullable = Root { value: 0 };

        assert_eq!(pullable.pull().unwrap(), Message::Data(1));
        assert_eq!(pullable.pull().unwrap(), Message::Data(2));
        assert_eq!(pullable.pull().unwrap(), Message::Data(3));
    }

    #[test]
    fn box_pullable_can_pull() {
        let mut pullable: Box<
            dyn Pullable<
                    ThreadId = DefaultThread,
                    Message = Message<usize, Trackable<&'static str>>,
                >,
        > = Box::new(Root { value: 0 });

        assert_eq!(pullable.pull().unwrap(), Message::Data(1));
        assert_eq!(pullable.pull().unwrap(), Message::Data(2));
        assert_eq!(pullable.pull().unwrap(), Message::Data(3));
    }

    #[test]
    fn box_dyn_pullable_chains_with_then() {
        let boxed: Box<
            dyn Pullable<
                    ThreadId = DefaultThread,
                    Message = Message<usize, Trackable<&'static str>>,
                >,
        > = Box::new(Root { value: 0 }.then(MockLine::new()));
        let mut chain = boxed.then(MockLine::new());

        // 1 → 2 → 4, then 2 → 6 → 16.
        assert_eq!(chain.pull().unwrap(), Message::Data(4));
        assert_eq!(chain.pull().unwrap(), Message::Data(16));
    }
}
