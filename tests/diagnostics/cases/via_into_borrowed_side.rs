// `via` into a borrowed side (`at_ref`): owning needs the side moved (`at`).
#![allow(unused)]
// hint: `at` moves a side
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Biunion, Line};
use areamy::{At, Via, Writes, biunion};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let merge = Biunion::of(join());
    let _out = head.via(merge.at_ref::<biunion::Left>())?;
    Ok(())
}
