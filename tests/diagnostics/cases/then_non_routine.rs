// `then` with a type that is no routine.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::{DefaultThread, Pullable, Trackable};

struct Nope;

fn main() -> Result<(), areamy::error::Error> {
    let buffer = areamy::pull::WriterBuffer::<usize, Trackable<&'static str>, DefaultThread>::new();
    let _chain = buffer.then(Nope);
    Ok(())
}
