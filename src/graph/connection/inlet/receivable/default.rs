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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::graph::Inlet;
    use crate::{Message, fatal};

    type Received = Result<Option<Message<usize>>, Error>;

    struct Input(fn() -> Received);

    impl Inlet for Input {
        type Message = Message<usize>;
    }

    impl Receivable for Input {
        fn try_recv(&mut self) -> Received {
            (self.0)()
        }
    }

    /// One input that is still open keeps them all open, and one that fails isn't passed over.
    #[test]
    fn many_inputs_read_as_one() {
        let data: fn() -> Received = || Ok(Some(Message::Data(1)));
        let empty: fn() -> Received = || Ok(None);
        let closed: fn() -> Received = || Err(closed!());
        let failed: fn() -> Received = || Err(fatal!("failed"));
        for (inputs, received) in [
            (vec![closed, empty, data], "Ok(Some(Data(1)))"),
            (vec![empty, closed], "Ok(None)"),
            (vec![closed, empty], "Ok(None)"),
            (vec![closed, closed], "Err(Closed)"),
            (vec![closed, empty, failed, data], "Err(Fatal(\"failed\"))"),
            (vec![], "Err(Closed)"),
        ] {
            let mut inputs: Vec<_> = inputs.into_iter().map(Input).collect();
            let result = inputs.try_recv().map_err(|error| error.kind);
            assert_eq!(format!("{result:?}"), received);
        }
    }
}
