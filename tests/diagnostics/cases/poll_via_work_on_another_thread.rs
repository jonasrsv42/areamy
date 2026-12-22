// A poll node `via` a work node on another thread: the thread mismatch prints too, and first.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::node::line::work::node::Node;
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::Line;
use areamy::{DefaultThread, Trackable, Via, Writes};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let head = thread
        .line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward))
        .input();
    let _input = head.writer()?;
    let tail: Line<'_, Node<usize, usize, Trackable<&'static str>, Other, Pass>> = Line::of(pass());
    let _out = head.via(tail)?;
    Ok(())
}
