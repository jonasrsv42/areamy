// `via` into a line that takes different data, with no writer to settle the signal.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Reads, Via};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _out = head.via(Line::of(text()))?.reader()?;
    Ok(())
}
