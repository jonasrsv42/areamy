use crate::error::Error;
use crate::graph::{Get, Message, Outputs, Unary};

/// [`Pushes`] sends the output of one node into the input of another, and nothing more. It doesn't
/// change who schedules them.
///
/// ```ignore
/// up.pushes(&down)?;
/// ```
///
/// This also lets us push backwards and make a cycle. So that a signal doesn't go around in it
/// forever it only gets through right behind some data.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be pushed from here",
    note = "pushing needs one open output: name one of several by `node.at_mut(Multiplicity)` (`at` moves the node), or open it, e.g. by `.output()`"
)]
pub trait Pushes: Outputs<Unary> {
    fn pushes<DataType>(&mut self, down: &impl Get<Self::Sink, Unary>) -> Result<(), Error>
    where
        Self::Message: Message<Data = DataType>;
}
