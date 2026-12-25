use crate::graph::Multiplicity;

/// The left input of a biunion, as in `node.at(Left)`.
#[derive(Clone, Copy)]
pub struct Left;
/// The right input of a biunion, as in `node.at(Right)`.
#[derive(Clone, Copy)]
pub struct Right;
impl Multiplicity for Left {}
impl Multiplicity for Right {}

/// One of the two inputs of a biunion, [Left] or [Right].
pub trait Side: Multiplicity {
    /// Picks this side of a pair, so `Left.pick(a, b)` is `a`.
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
