use crate::graph::Multiplicity;

#[derive(Clone, Copy)]
pub struct Left;
#[derive(Clone, Copy)]
pub struct Right;
impl Multiplicity for Left {}
impl Multiplicity for Right {}
