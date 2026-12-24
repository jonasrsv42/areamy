/// One per output side of a bifurcation node: its fan-outs or pending signals.
#[derive(Default)]
pub struct Sides<LeftType, RightType> {
    pub left: LeftType,
    pub right: RightType,
}
