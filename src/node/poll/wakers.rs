use crate::poll::Context;
use crate::wake::LocalWaker;

/// What a poll node hands its routine at construction, to wake the node's phases by; when is the
/// routine's [contract](crate::poll::RoutineFactory#contract). Where a node has several inputs or
/// outputs, their wakers come as its bundle, e.g. a biunion's `Wakers<Inputs<LocalWaker>>`, read as
/// `wakers.input.left`.
///
/// Polls don't follow wake order: see [wake order](crate::poll#wake-order).
pub struct Wakers<InputType = LocalWaker, OutputType = LocalWaker> {
    /// Wakes the input phase, which drains the input edge.
    pub input: InputType,
    /// The very context the routine is polled with: its wakers `will_wake` the `cx` a future sees,
    /// and its timer re-polls the routine at a deadline.
    pub work: Context,
    /// Wakes the output phase, which drains the routine's output.
    pub output: OutputType,
}
