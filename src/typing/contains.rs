use crate::error::Error;
/// [`Contains`] is a trait that allows `Self` to declare that it contains
/// something. It is useful for areamy nodes to restrict inputs/outputs
/// to contain certain data.
pub trait Contains<Item> {
    fn get(&self) -> Result<&Item, Error>;
}
