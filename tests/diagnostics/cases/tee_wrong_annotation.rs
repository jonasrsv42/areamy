// `tee::<String>` on a line that yields `usize`.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Tees, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut head = Line::of(pass());
    let _input = head.writer()?;
    let _side = head.tee::<String>()?;
    Ok(())
}
