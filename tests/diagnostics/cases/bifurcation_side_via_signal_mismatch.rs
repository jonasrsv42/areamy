// A bifurcation side `via` a line that takes another signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Bifurcation, BifurcationConstraint, Line, LineConstraint};
use areamy::{At, DefaultThread, Trackable, Via, bifurcation};

fn main() -> Result<(), areamy::error::Error> {
    let router: Bifurcation<
        '_,
        BifurcationConstraint<usize, usize, usize, Trackable<&'static str>, DefaultThread, Split>,
    > = Bifurcation::of(split());
    let tail: Line<'_, LineConstraint<usize, usize, Trackable<usize>, DefaultThread, Pass>> =
        Line::of(pass());
    let _out = router.at::<bifurcation::Left>().via(tail)?;
    Ok(())
}
