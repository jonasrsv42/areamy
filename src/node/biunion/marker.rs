use crate::graph::Multiplicity;

#[derive(Clone, Copy)]
pub struct Left;
#[derive(Clone, Copy)]
pub struct Right;
impl Multiplicity for Left {}
impl Multiplicity for Right {}

/// A biunion's input side: [Left] or [Right].
pub trait Side: Multiplicity {
    /// This side's one of a left/right pair.
    fn pick<'a, T>(self, left: &'a mut T, right: &'a mut T) -> &'a mut T;
}

impl Side for Left {
    fn pick<'a, T>(self, left: &'a mut T, _right: &'a mut T) -> &'a mut T {
        left
    }
}

impl Side for Right {
    fn pick<'a, T>(self, _left: &'a mut T, right: &'a mut T) -> &'a mut T {
        right
    }
}
