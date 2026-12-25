/// A left and a right of something, one for each input of a biunion. `Inputs<T>` has the same type
/// on both sides.
#[derive(Default, Clone, Copy)]
pub struct Inputs<LeftType, RightType = LeftType> {
    pub left: LeftType,
    pub right: RightType,
}
