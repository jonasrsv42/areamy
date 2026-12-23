// `via` from a bifurcation whose side isn't named.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Bifurcation, Line};
use areamy::{Reads, Via, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let router = head.via(Bifurcation::of(split()))?;
    let _out = router.via(Line::of(pass()))?.reader()?;
    Ok(())
}
