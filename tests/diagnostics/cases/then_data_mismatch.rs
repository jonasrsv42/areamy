// `then` with a routine that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Pullable, Trackable};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<usize, Trackable<&'static str>, DefaultThread>::new();
    let _chain = buffer.then(text());
    Ok(())
}
