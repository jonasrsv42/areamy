// Poll: `via` into a line that takes different data.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll;
use areamy::{DefaultThread, Via, Writes};

async fn forward_text(
    _input: areamy::poll::future::Receiver<String>,
    _output: areamy::poll::future::Sender<String>,
) -> Result<(), areamy::error::Error> {
    Ok(())
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread.line(forward).input();
    let _input = head.writer()?;
    let tail = thread.line(forward_text);
    let _out = head.via(tail)?;
    Ok(())
}
