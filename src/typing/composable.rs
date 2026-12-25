use crate::error::Error;
/// [`Composable`] is a trait that allows an object to compose an instance of `Self` with
/// type `With` to produce type `To`.
///
/// Nodes can use this to attach what they computed to the message it came from. By having types
/// implement this trait we punt the issue of deciding if a computation is a transformation or
/// addition to the type level.
///
/// Typically primitive types are transforms, where `To` is just `With`. But a composite type can
/// aggregate information through the graph, e.g. what audio frame led to what text transcription:
///
/// ```
/// # use areamy::{Composable, Error};
/// # struct Audio;
/// # struct Text;
/// impl Composable<Text> for Audio {
///     type To = (Audio, Text);
///     fn compose(self, text: Text) -> Result<(Audio, Text), Error> {
///         Ok((self, text))
///     }
/// }
/// ```
pub trait Composable<With> {
    /// [Composable::To] is the unique type produced by Self with With
    type To;

    /// Create the instance of `Self::To`, consuming self so that we can move fields into the new
    /// type without cloning.
    fn compose(self, argument: With) -> Result<Self::To, Error>;
}

/// [`Decomposable`] is the inverse of [`Composable`]. It takes an `Item` out of `Self` and leaves the
/// [`Remainder`](Decomposable::Remainder).
///
/// This is useful when a node needs e.g. the audio samples of a message for processing, and then
/// wants to compose the remainder with the result.
pub trait Decomposable<Item> {
    /// What remains after extracting `Item`.
    type Remainder;

    fn decompose(self) -> Result<(Item, Self::Remainder), Error>;
}
