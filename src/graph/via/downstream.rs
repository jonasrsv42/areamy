use crate::error::Error;

/// [`Downstream`] is how a node takes ownership of its upstream: schedule + data. areamy's work
/// nodes implement it in [crate::work], poll builders next to their builders.
///
/// It is the extension point for custom work nodes. Take the upstream through
/// [crate::work::Upstream] (a whole node, or a side moved with [crate::At::at]), feed it this
/// node's input, and own it:
///
/// ```ignore
/// impl<Up> Downstream<Up, Frame> for MyNode
/// where
///     // MyNode: Get<sink> + Add<Workable>
///     Up: Upstream<'static, Frame, Signal, ThreadId = Thread>,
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
/// The signal and thread come from the node's own types: for one data type, a node takes one
/// upstream signal, one thread and one runtime.
///
/// Poll builders take an [crate::poll::AsyncParent] instead.
///
/// `DataType` is a trait parameter so the caller may state it.
#[diagnostic::on_unimplemented(
    message = "`{UpstreamType}` cannot be an owning upstream of `{Self}`",
    label = "no owning edge from `{UpstreamType}` into this",
    note = "a node with several sides needs one named: `up.at::<Side>().via(down.at::<Side>())`",
    note = "an owning edge moves its ends: `at` moves a side, `at_mut` / `at_ref` only borrow",
    note = "a work node cannot own a poll builder and a poll node cannot own a work node: bridge with a Sync input (`.input()` + `pushes`)"
)]
pub trait Downstream<UpstreamType, DataType> {
    /// What `via` returns: this node, or the resolved builder.
    type Out;
    /// Owns `upstream`: `down.own(up)` is `up.via(down)`.
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error>;
}

/// A boxed downstream takes its upstream like the node inside, and stays boxed.
impl<UpstreamType, DataType, DownstreamType> Downstream<UpstreamType, DataType>
    for Box<DownstreamType>
where
    DownstreamType: Downstream<UpstreamType, DataType>,
{
    type Out = Box<DownstreamType::Out>;
    fn own(self, upstream: UpstreamType) -> Result<Self::Out, Error> {
        Ok(Box::new((*self).own(upstream)?))
    }
}
