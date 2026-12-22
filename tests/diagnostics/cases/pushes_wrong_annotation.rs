// `pushes::<String>` on an edge that carries `usize`.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::Line;
use areamy::{Pushes, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let mut head = Line::of(pass());
    let _input = head.writer()?;
    let tail = Line::of(pass());
    head.pushes::<String>(&tail)?;
    Ok(())
}
