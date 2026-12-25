use super::RoutineFactory;

/// What a poll node takes as its routine. That is an async fn or a [RoutineFactory], see
/// [Routines](crate::poll#routines). `Marker` tells the two apart and is always inferred.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be the routine of this poll node",
    note = "pass an `async fn` from the node's input to its output, e.g. `async fn(Receiver<In>, Sender<Out>) -> Result<(), Error>`",
    note = "several inputs are one parameter, and so are several outputs: a bundle, e.g. `Inputs<Receiver<Left>, Receiver<Right>>`",
    note = "for a hand-written routine, pass a closure that makes it from `{WakersType}`"
)]
pub trait IntoRoutineFactory<'params, WakersType, Marker> {
    type Factory: RoutineFactory<'params, WakersType>;
    fn into_factory(self) -> Self::Factory;
}

impl<'params, WakersType, F> IntoRoutineFactory<'params, WakersType, ()> for F
where
    F: RoutineFactory<'params, WakersType>,
{
    type Factory = F;
    fn into_factory(self) -> F {
        self
    }
}
