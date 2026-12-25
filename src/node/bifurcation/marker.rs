use crate::graph::Multiplicity;

/// The left output of a bifurcation, as in `node.at(Left)`.
#[derive(Clone, Copy)]
pub struct Left;
/// The right output of a bifurcation, as in `node.at(Right)`.
#[derive(Clone, Copy)]
pub struct Right;
impl Multiplicity for Left {}
impl Multiplicity for Right {}
