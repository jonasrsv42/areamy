/// A left and a right of something, one for each output of a bifurcation.
#[derive(Default)]
pub struct Sides<LeftType, RightType> {
    pub left: LeftType,
    pub right: RightType,
}
