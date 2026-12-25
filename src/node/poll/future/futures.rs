/// Where a [FutureRoutine](super::FutureRoutine) gets its next future from, since one future only
/// lasts until the next Flush. An [FnMut] can make a new one every time.
pub trait Futures<InputType, OutputType, Fut>: Sized {
    /// Makes the next future. Also gives `self` back if it can make another one after that.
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
