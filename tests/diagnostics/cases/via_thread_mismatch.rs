// `via` into a line that lives on another thread.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Line, LineTypes};
use areamy::{DefaultThread, Trackable, Via};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let head: Line<'_, LineTypes<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let tail: Line<'_, LineTypes<usize, usize, Trackable<&'static str>, Other, Pass>> =
        Line::of(pass());
    let _out = head.via(tail)?;
    Ok(())
}
