/// One per input side of a biunion node: its edges, parents, phases or wakers. `Inputs<T>` is a `T`
/// for each.
#[derive(Default, Clone, Copy)]
pub struct Inputs<LeftType, RightType = LeftType> {
    pub left: LeftType,
    pub right: RightType,
}
