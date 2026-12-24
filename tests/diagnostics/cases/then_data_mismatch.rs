// `then` with a routine that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Message, Pullable};

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<Message<usize>, DefaultThread>::new();
    let _chain = buffer.then(text());
    Ok(())
}
