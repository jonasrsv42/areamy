use crate::wake::LocalWaker;

/// One step of a node, such as reading its input or writing its output. It has a waker of its own
/// so that each step can be polled by itself.
pub struct Phase<T> {
    pub target: T,
    pub waker: LocalWaker,
}
