// `writer` into a biunion without naming a side.
#![allow(unused)]
// hint: `node.at_ref(Multiplicity)`
include!("../../../src/graph/misuse/routines.rs");
use areamy::Writes;
use areamy::work::Biunion;

fn main() -> Result<(), areamy::error::Error> {
    let merge = Biunion::of(join());
    let _input = merge.writer::<usize>()?;
    Ok(())
}
