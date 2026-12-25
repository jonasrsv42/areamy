/// The futures of a [FutureRoutine](super::FutureRoutine), like an iterator handed each segment's
/// ends: one per segment from an [FnMut], a single one from [once::factory](super::once::factory).
pub trait Futures<InputType, OutputType, Fut> {
    /// The next segment's future; `None` once there are no more.
    fn next(&mut self, input: InputType, output: OutputType) -> Option<Fut>;
    /// Whether every future was made.
    fn spent(&self) -> bool;
}

impl<InputType, OutputType, F, Fut> Futures<InputType, OutputType, Fut> for F
where
    F: FnMut(InputType, OutputType) -> Fut,
{
    fn next(&mut self, input: InputType, output: OutputType) -> Option<Fut> {
        Some(self(input, output))
    }

    fn spent(&self) -> bool {
        false
    }
}
