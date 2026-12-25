use crate::error::Error;
use crate::graph::{Get, Message, Outputs, Unary};

/// [`Pushes`] is the data-only edge: `up.pushes(&down)?`. `up` keeps running where it is and
/// pushes into `down`'s input.
///
/// Each end is a single one; name one of several with [crate::At::at_mut] (upstream) or
/// [crate::At::at_ref] (downstream). The data type is an optional annotation:
/// `up.pushes::<Frame>(&down)?`.
///
/// Signals follow data ([crate::edge::policy::FollowData]): a push can be a back-edge, where
/// forwarding every signal would loop.
///
/// ```ignore
/// up.pushes(&down)?;
/// router.at_mut(Right).pushes(&noise)?;
/// up.pushes::<Frame>(&merge.at_ref(Left))?;
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be pushed from here",
    note = "pushing needs one open output: name one of several by `node.at_mut(Multiplicity)` (`at` moves the node), or open it, e.g. by `.output()`"
)]
pub trait Pushes: Outputs<Unary> {
    /// Pushes this node's output into `down`'s input.
    fn pushes<DataType>(&mut self, down: &impl Get<Self::Sink, Unary>) -> Result<(), Error>
    where
        Self::Message: Message<Data = DataType>;
}
