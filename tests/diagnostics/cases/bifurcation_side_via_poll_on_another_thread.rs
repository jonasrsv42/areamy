// A bifurcation side `via` a poll builder on another thread: the thread mismatch prints first.
#![allow(unused)]
include!("../../../src/graph/misuse/routines.rs");
use areamy::poll::{self, future::line::FutureRoutine};
use areamy::work::{Bifurcation, BifurcationConstraint};
use areamy::{At, DefaultThread, Trackable, Via, bifurcation};

areamy::thread_id!(Other);

fn main() -> Result<(), areamy::error::Error> {
    let mut other = poll::Thread::<Other>::new();
    let router: Bifurcation<
        '_,
        BifurcationConstraint<usize, usize, usize, Trackable<&'static str>, DefaultThread, Split>,
    > = Bifurcation::of(split());
    let tail = other.line::<_, _, Trackable<&'static str>, _>(FutureRoutine::factory(forward));
    let _node = router.at::<bifurcation::Left>().via(tail)?;
    Ok(())
}
