/// [`BoxAs`] boxes a type as a `dyn Trait` where the trait is generic.
///
/// Stable Rust can't write that cast for a generic target, so we implement this once per trait we
/// want to box as. It lets a node have one generic [Get](crate::graph::Get) instead of one per
/// trait.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be boxed as `{ConnectionType}`",
    label = "only a sink can be boxed here, as a `dyn` sink such as `dyn work::Sink + Send + Sync`"
)]
pub trait BoxAs<ConnectionType: ?Sized> {
    fn box_as(self) -> Box<ConnectionType>;
}
