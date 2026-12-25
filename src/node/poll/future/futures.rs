/// The futures of a [FutureRoutine](super::FutureRoutine), one per segment: endless from an [FnMut],
/// a single one from [once::factory](super::once::factory).
pub trait Futures<InputType, OutputType, Fut>: Sized {
    /// The next segment's future, given its ends, and the futures after it, if any.
    fn next(self, input: InputType, output: OutputType) -> (Fut, Option<Self>);
}

impl<InputType, OutputType, F, Fut> Futures<InputType, OutputType, Fut> for F
where
    F: FnMut(InputType, OutputType) -> Fut,
{
    fn next(mut self, input: InputType, output: OutputType) -> (Fut, Option<Self>) {
        (self(input, output), Some(self))
    }
}
