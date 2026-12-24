// A work node `via` a poll builder on another thread: the thread mismatch prints too, and first.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::{Line, LineConstraint};
use areamy::{DefaultThread, Trackable, Via, Writes};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let mut other = poll::Thread::<Other>::new();
    let head: Line<'_, LineConstraint<usize, usize, Trackable<&'static str>, DefaultThread, Pass>> =
        Line::of(pass());
    let _input = head.writer()?;
    let tail = other.line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward));
    let _node = head.via(tail)?;
    Ok(())
}
