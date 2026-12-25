// `schedules` on a biunion whose side isn't named.
#![allow(unused)]
// hint: `.at_mut(Multiplicity)`
include!("../../../src/graph/misuse/routines.rs");
use areamy::work::{Biunion, Line};
use areamy::{Schedules, Writes};

fn main() -> Result<(), areamy::error::Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    Biunion::of(join()).schedules(head)?;
    Ok(())
}
