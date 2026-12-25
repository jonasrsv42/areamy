/// One per input side of a biunion node, such as its wakers, or the receivers its async fn takes.
/// `Inputs<T>` is a `T` for each.
#[derive(Default, Clone, Copy)]
pub struct Inputs<LeftType, RightType = LeftType> {
    pub left: LeftType,
    pub right: RightType,
}
