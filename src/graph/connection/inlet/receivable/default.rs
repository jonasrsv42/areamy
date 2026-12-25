use crate::closed;
use crate::error::Error;
use crate::graph::Receivable;

/// Many inputs read as if they were one, which is closed once all of them are.
impl<T: Receivable> Receivable for Vec<T> {
    fn try_recv(&mut self) -> Result<Option<Self::Message>, Error> {
        let mut all_closed = true;
        for input in self.iter_mut() {
            match input.try_recv() {
                Ok(Some(msg)) => return Ok(Some(msg)),
                Ok(None) => all_closed = false,
                Err(e) if e.is_closed() => continue,
                Err(e) => return Err(e),
            }
        }
        if all_closed { Err(closed!()) } else { Ok(None) }
    }
}
