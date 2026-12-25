// `via` into a line whose routine has the methods but not the explicit `impl LineRoutine`.
#![allow(unused)]
// hint: explicit `impl LineRoutine
include!("../../../src/graph/misuse/routines.rs");
use areamy::Error;
use areamy::work::Line;
use areamy::{Reads, Via, Writes};

struct Double(Option<usize>);
impl areamy::Send<usize> for Double {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.0 = Some(message * 2);
        Ok(())
    }
}
impl areamy::Next<usize> for Double {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.0.take())
    }
}
impl areamy::Flush for Double {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

fn main() -> Result<(), Error> {
    let head = Line::of(pass());
    let _input = head.writer()?;
    let _out = head.via(Line::of(Double(None)))?.via(Line::of(pass()))?.reader()?;
    Ok(())
}
