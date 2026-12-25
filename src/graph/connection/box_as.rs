/// [`BoxAs`] boxes a type as a `dyn Trait` where the trait is generic.
///
/// Stable Rust can't write that cast for a generic target, so we implement this once per trait we
/// want to box as. It lets a node have one generic [Get](crate::graph::Get) instead of one per
/// trait.
#[diagnostic::on_unimplemented(
    message = "`{Self}` cannot be lifted into `{ConnectionType}`",
    label = "only `dyn work::Sink` or `dyn poll::Sink` (+ Send + Sync) are lift targets"
)]
pub trait BoxAs<ConnectionType: ?Sized> {
    fn box_as(self) -> Box<ConnectionType>;
}
