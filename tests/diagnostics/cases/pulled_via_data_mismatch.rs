// `via` from a pulled source into a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{self, Line};
use areamy::{DefaultThread, Trackable, Via};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<usize, Trackable<&'static str>, DefaultThread>::new();
    let _out = work::Pulled::of(buffer).via(Line::of(text()))?;
    Ok(())
}
