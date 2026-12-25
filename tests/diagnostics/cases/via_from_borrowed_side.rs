// `via` from a borrowed side (`at_mut`): being owned needs the side moved (`at`).
#![allow(unused)]
// hint: move a side with `at`
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Bifurcation, Line};
use areamy::{At, Reads, Via, Writes, bifurcation};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let mut router = head.via(Bifurcation::of(split()))?;
    let _out = router
        .at_mut::<bifurcation::Left>()
        .via(Line::of(pass()))?
        .reader()?;
    Ok(())
}
