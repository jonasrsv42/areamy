// `via` into the biunion side that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Biunion, Line};
use areamy::{At, Reads, Via, Writes, biunion};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _out = head
        .via(Biunion::of(join()).at::<biunion::Right>())?
        .reader()?;
    Ok(())
}
