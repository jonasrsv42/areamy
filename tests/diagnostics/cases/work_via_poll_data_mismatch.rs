// A work node `via` a poll node of different data: the data mismatch prints too, and first.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll;
use areamy::work::Line;
use areamy::{DefaultThread, Via, Writes};

async fn forward_text(
    _input: areamy::poll::future::Receiver<String>,
    _output: areamy::poll::future::Sender<String>,
) -> Result<(), areamy::error::Error> {
    Ok(())
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _node = head.via(thread.line(forward_text))?;
    Ok(())
}
