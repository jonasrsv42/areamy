use crate::poll::Context;
use crate::wake::LocalWaker;

/// How a routine gets its node going again, since a phase is only polled when somebody wakes it.
/// What to wake and when is the routine's [contract](crate::poll::RoutineFactory#contract).
///
/// With several inputs there is one waker for each, as in `wakers.input.left`.
pub struct Wakers<InputType = LocalWaker, OutputType = LocalWaker> {
    /// Wake it when you have room for more input.
    pub input: InputType,
    /// The same context the routine is polled with. Use it to wake the routine from outside a poll,
    /// or to have its timer wake it at a deadline.
    pub work: Context,
    /// Wake it when you have output to give.
    pub output: OutputType,
}
