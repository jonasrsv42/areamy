// `writer::<String>` on a line that takes `usize`.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::Writes;
use areamy::work::Line;

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer::<String>()?;
    Ok(())
}
