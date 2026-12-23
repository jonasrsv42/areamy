// Poll: `via` into a line that lives on another thread.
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
        .input();
    let tail = other.line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward));
    let _out = head.via(tail)?;
    Ok(())
}
