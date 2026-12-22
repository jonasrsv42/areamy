// `pushes` to the biunion side that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Biunion, Line};
use areamy::{At, Pushes, Writes, biunion};

fn main() -> Result<(), areamy::error::Error> {
    let mut head = Line::of(pass());
    let _input = head.writer()?;
    let merge = Biunion::of(join());
    head.pushes(&merge.at_ref::<biunion::Right>())?;
    Ok(())
}
