use crate::wake;

mod default;

/// [`Schedule`] is a connection we can leave a waker with, to be woken when it is worth trying
/// again. When exactly that is depends on the implementation.
///
/// We leave the waker once up front instead of after each refusal, otherwise the wake could slip by
/// just before we have registered.
pub trait Schedule {
    fn schedule(&mut self, waker: wake::Waker);
}
