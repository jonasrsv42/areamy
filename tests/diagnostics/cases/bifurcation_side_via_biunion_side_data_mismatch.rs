// `via` from a bifurcation side into the biunion side that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Bifurcation, Biunion, Line};
use areamy::{At, Reads, Via, Writes, bifurcation, biunion};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let router = head.via(Bifurcation::of(split()))?;
    let _out = router
        .at::<bifurcation::Right>()
        .via(Biunion::of(join()).at::<biunion::Right>())?
        .reader()?;
    Ok(())
}
