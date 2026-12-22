// `via::<String>` on an edge that carries `usize`.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Reads, Via, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _out = head.via::<String>(Line::of(pass()))?.reader()?;
    Ok(())
}
