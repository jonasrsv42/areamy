// `pushes` from a pulled source to a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{self, Line};
use areamy::{DefaultThread, Pushes, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<usize, Trackable<&'static str>, DefaultThread>::new();
    let mut pulled = work::Pulled::of(buffer);
    pulled.pushes(&Line::of(text()))?;
    Ok(())
}
