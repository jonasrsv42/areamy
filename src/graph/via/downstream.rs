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
    message = "`{UpstreamType}` can't be owned by `{Self}`",
    label = "can't own it here",
    note = "a node with several inputs or outputs needs one named by `at`, which moves it: `up.at(Multiplicity).via(down.at(Multiplicity))`; `at_mut` / `at_ref` only borrow",
    note = "a routine is not a node: wrap it, e.g. `up.via(Line::of(routine))`"
)]
pub trait Downstream<UpstreamType> {
    /// What we get back from `via`, usually the node itself.
    type Out;
    /// `up.via(down)` ends up here as `down.own(up)`.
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
