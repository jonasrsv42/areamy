use crate::error::Error;

/// [`Downstream`] is how a node takes ownership of its upstream: schedule + data. areamy's work
/// nodes implement it in [crate::work], poll nodes beside their definitions.
///
/// It is the extension point for custom work nodes. Take the upstream through
/// [crate::work::Upstream] (a whole node, or a side moved with [crate::At::at]), feed it this
/// node's input, and own it:
///
/// ```ignore
/// impl<Up> Downstream<Up> for MyNode
/// where
///     // MyNode: Edge<In> + Get<sink> + Add<Workable>
///     Up: Upstream<'static, Message = <Self as Edge<In>>::Message, ThreadId = Thread>,
/// {
///     type Out = Self;
///     fn own(mut self, upstream: Up) -> Result<Self, Error> {
///         let upstream = upstream.feed(Get::get(&self)?)?;
///         Add::add(&mut self, upstream)?;
///         Ok(self)
///     }
/// }
/// ```
///
/// The message and thread come from the node's own types: an end takes upstreams of one message,
/// one thread and one runtime.
///
/// Poll nodes take an [crate::poll::Upstream] instead.
#[diagnostic::on_unimplemented(
    message = "`{UpstreamType}` cannot be an owning upstream of `{Self}`",
    label = "no owning edge from `{UpstreamType}` into this",
    note = "a node with several sides needs one named: `up.at::<Side>().via(down.at::<Side>())`",
    note = "an owning edge moves its ends: `at` moves a side, `at_mut` / `at_ref` only borrow",
    note = "a work node cannot own a poll node and a poll node cannot own a work node: bridge with a Sync input (`.input()` + `pushes`)"
)]
pub trait Downstream<UpstreamType> {
    /// What `via` returns: this node, or a poll node with that input wired.
    type Out;
    /// Owns `upstream`: `down.own(up)` is `up.via(down)`.
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error>;
}

/// A boxed downstream takes its upstream like the node inside, and stays boxed.
impl<UpstreamType, DownstreamType> Downstream<UpstreamType> for Box<DownstreamType>
where
    DownstreamType: Downstream<UpstreamType>,
{
    type Out = Box<DownstreamType::Out>;
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        Ok(Box::new((*self).own(upstream)?))
    }
}
