// `reader::<String>` on a line that yields `usize`.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Reads, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _out = head.reader::<String>()?;
    Ok(())
}
