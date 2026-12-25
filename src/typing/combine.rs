use crate::error::Error;

/// [`Combine`] turns many instances of `Self` into one `Combined`, e.g. when blocking N audio
/// frames into one.
///
/// Where [`Composable`](crate::typing::Composable) is 1:1 and
/// [`Generates`](crate::typing::Generates) is 1:many this is many:1.
///
/// ```
/// # use areamy::{Combine, Error};
/// # struct Frame(Vec<f32>);
/// impl Combine for Frame {
///     type Combined = Vec<f32>;
///     fn combine(frames: Vec<Frame>) -> Result<Vec<f32>, Error> {
///         Ok(frames.into_iter().flat_map(|frame| frame.0).collect())
///     }
/// }
/// ```
pub trait Combine {
    type Combined;

    /// Takes the items by value, so that we can move their data without cloning.
    fn combine(items: Vec<Self>) -> Result<Self::Combined, Error>
    where
        Self: Sized;
}
