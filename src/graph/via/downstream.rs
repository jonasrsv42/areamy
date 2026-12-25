use crate::error::Error;

/// [`Downstream`] is the receiving side of [crate::Via]. Implement it to let your own node own
/// others.
///
/// For a [work](crate::work) node we give the upstream somewhere to push, and then keep it so that
/// we can schedule it.
///
/// ```ignore
/// let upstream = upstream.feed(self.get()?)?;
/// self.add(upstream)?;
/// ```
///
/// See [crate::graph::tests::Node] for a whole node.
#[diagnostic::on_unimplemented(
    message = "`{UpstreamType}` cannot be an owning upstream of `{Self}`",
    label = "no owning edge here",
    note = "a node with several inputs or outputs needs one named by `at`, which moves it: `up.at(Multiplicity).via(down.at(Multiplicity))`; `at_mut` / `at_ref` only borrow"
)]
pub trait Downstream<UpstreamType> {
    /// What we get back from `via`, usually the node itself.
    type Out;
    /// Owns `upstream`: `down.own(up)` is `up.via(down)`.
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error>;
}

impl<UpstreamType, DownstreamType> Downstream<UpstreamType> for Box<DownstreamType>
where
    DownstreamType: Downstream<UpstreamType>,
{
    type Out = Box<DownstreamType::Out>;
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        Ok(Box::new((*self).own(upstream)?))
    }
}
