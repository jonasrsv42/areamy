// Poll: a node with `.output()` `via` a line on another thread: it can't be owned, and no more.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::{DefaultThread, Trackable, Via, Writes};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let mut thread = poll::Thread::<DefaultThread>::new();
    let mut other = poll::Thread::<Other>::new();
    let head = thread
        .line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward))
        .input()
        .output();
    let tail = other.line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward));
    let _out = head.via(tail)?;
    Ok(())
}
