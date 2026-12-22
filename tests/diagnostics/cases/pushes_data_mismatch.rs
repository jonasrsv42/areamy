// `pushes` to a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Pushes, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut head = Line::of(pass());
    let _input = head.writer()?;
    let tail = Line::of(text());
    head.pushes(&tail)?;
    Ok(())
}
