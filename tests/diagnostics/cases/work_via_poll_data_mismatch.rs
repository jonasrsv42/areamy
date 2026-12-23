// A work node `via` a poll builder of different data: the data mismatch prints too, and first.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::Line;
use areamy::{DefaultThread, Via, Writes};

fn forward_text(
    _input: areamy::poll::future::input::Receiver<String>,
    _output: areamy::poll::future::output::Sender<String>,
) -> BoxFuture {
    Box::pin(async move { Ok(()) })
}

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _node = head.via(thread.line(FutureRoutine::factory(forward_text)))?;
    Ok(())
}
