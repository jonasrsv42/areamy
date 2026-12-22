// `via` from a bifurcation side into a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Bifurcation, Line};
use areamy::{At, Reads, Via, Writes, bifurcation};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let router = head.via(Bifurcation::of(split()))?;
    let _out = router
        .at::<bifurcation::Left>()
        .via(Line::of(text()))?
        .reader()?;
    Ok(())
}
