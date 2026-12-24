/// One per input side of a biunion node: its edges, parents, phases or wakers.
#[derive(Default, Clone, Copy)]
pub struct Inputs<LeftType, RightType> {
    pub left: LeftType,
    pub right: RightType,
}
