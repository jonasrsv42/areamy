use crate::graph::Schedule;
use crate::wake;

impl<T: Schedule + ?Sized> Schedule for Box<T> {
    fn schedule(&mut self, waker: wake::Waker) {
        T::schedule(self.as_mut(), waker);
    }
}
