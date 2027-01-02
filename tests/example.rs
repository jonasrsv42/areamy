//! Small graphs, a good place to start reading.

use areamy::error::Error;
use areamy::poll::future::{Input, Receiver, Sender};
use areamy::thread::Join;
use areamy::work::Line;
use areamy::{
    Accept, Closeable, Message, Pushable, Pushes, Reads, Streams, Tees, TrySend, Via, Writes, poll,
};
use std::collections::VecDeque;

pub struct AddOne {
    output: VecDeque<usize>,
}

impl Default for AddOne {
    fn default() -> Self {
        Self::new()
    }
}

impl AddOne {
    pub fn new() -> Self {
        Self {
            output: VecDeque::new(),
        }
    }
}

impl areamy::Send<usize> for AddOne {
    fn send(&mut self, message: usize) -> Result<(), areamy::error::Error> {
        self.output.push_back(message + 1);
        Ok(())
    }
}

impl areamy::Next<usize> for AddOne {
    fn next(&mut self) -> Result<Option<usize>, areamy::error::Error> {
        Ok(self.output.pop_front())
    }
}

impl areamy::Flush for AddOne {
    fn flush(&mut self) -> Result<(), areamy::error::Error> {
        Ok(())
    }
}

impl areamy::LineRoutine<usize, usize> for AddOne {}

#[test]
fn simple_sync() -> Result<(), areamy::error::Error> {
    let inputs = Line::of(AddOne::new());
    let middle = Line::of(AddOne::new());
    let outputs = Line::of(AddOne::new());

    let writer = inputs.writer()?;
    let outputs = inputs.via(middle)?.via(outputs)?;
    let reader = outputs.reader()?;

    let mut io = areamy::LineIo::new(writer, reader);

    io.push(areamy::Message::Data(1))?;
    io.push(areamy::Message::Data(2))?;

    assert_eq!(io.read().unwrap(), areamy::Message::Data(4));
    assert_eq!(io.read().unwrap(), areamy::Message::Data(5));

    Ok(())
}

areamy::thread_id!(HelperThread);

#[test]
fn sync_multithread() -> Result<(), areamy::error::Error> {
    // Example of multithreaded graph.

    let inputs = Line::of(AddOne::new());
    let middle = Line::of(AddOne::new());
    let outputs = Line::of(AddOne::new());

    let writer = inputs.writer()?;
    let mut middle = inputs.via(middle)?;

    // Middle, on the `HelperThread`, pushes into outputs on the main thread.
    middle.pushes(&outputs)?;

    // The helper thread works on the inputs → middle subgraph.
    let helper_thread = middle.stream::<HelperThread>();

    let reader = outputs.reader()?;
    let mut io = areamy::LineIo::new(writer, reader);

    std::thread::scope(|s| {
        // Start the helper thread (consumes thread, returns handle).
        let _handle = helper_thread.start(s);

        // Helper thread will run the computation in the first two nodes.
        io.push(areamy::Message::Data(1)).unwrap();
        io.push(areamy::Message::Data(2)).unwrap();

        // Main thread runs computation in the final output node.
        assert_eq!(io.read().unwrap(), areamy::Message::Data(4));
        assert_eq!(io.read().unwrap(), areamy::Message::Data(5));

        // Close the writer so the helper thread can exit before scope
        // waits for it. Without this, scope would deadlock waiting for
        // a helper thread blocked on `wait_front()`.
        io.close().unwrap();
    });

    Ok(())
}

#[test]
fn simple_nosync() -> Result<(), areamy::error::Error> {
    // Nosync is useful to avoid unnecessary mutexes.
    // each connection is lockfree, at the cost of not being `Sync`.

    let inputs = areamy::pull::WriterBuffer::new();
    let writer = inputs.writer()?;

    let outputs = inputs
        .via(areamy::pull::Line::of(AddOne::new()))?
        .via(areamy::pull::Line::of(AddOne::new()))?
        .via(areamy::pull::Line::of(AddOne::new()))?;

    let reader = areamy::pull::Reader::new(outputs);

    let mut io = areamy::LineIo::new(writer, reader);

    io.push(areamy::Message::Data(1))?;
    io.push(areamy::Message::Data(2))?;

    assert_eq!(io.read().unwrap(), areamy::Message::Data(4));
    assert_eq!(io.read().unwrap(), areamy::Message::Data(5));

    Ok(())
}

areamy::thread_id!(IoThread);

async fn double(input: Receiver<usize>, output: Sender<usize>) -> Result<(), Error> {
    while let Input::Data(value) = input.recv().await? {
        output.send(value * 2).await?;
    }
    Ok(())
}

/// `double` as a routine written by hand: it holds one value, and refuses the next until that is
/// taken.
struct Double {
    value: Option<usize>,
    refused: bool,
    flushing: bool,
    wakers: poll::Wakers,
}

impl Double {
    fn new(wakers: poll::Wakers) -> Self {
        Self {
            value: None,
            refused: false,
            flushing: false,
            wakers,
        }
    }
}

impl TrySend<usize> for Double {
    fn try_send(&mut self, value: usize) -> Result<Accept<usize>, Error> {
        if self.value.is_some() {
            self.refused = true;
            return Ok(Accept::Full(value));
        }
        self.value = Some(value * 2);
        self.wakers.output.wake();
        Ok(Accept::Accepted)
    }
}

impl areamy::Next<usize> for Double {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        if std::mem::take(&mut self.refused) {
            self.wakers.input.wake();
        }
        Ok(self.value.take())
    }
}

impl areamy::Flush for Double {
    fn flush(&mut self) -> Result<(), Error> {
        self.flushing = true;
        Ok(())
    }
}

impl areamy::Poll for Double {
    fn poll(&mut self, _: &mut poll::Context) -> Result<core::task::Poll<()>, Error> {
        Ok(match std::mem::take(&mut self.flushing) {
            true => core::task::Poll::Ready(()),
            false => core::task::Poll::Pending,
        })
    }
}

impl poll::LineRoutine<usize, usize> for Double {}

/// Async fns and a routine written by hand, in one chain.
#[test]
fn poll_chain() -> Result<(), Error> {
    let mut io = poll::Thread::<IoThread>::new();

    let inputs = io.line(double).input();
    let mut writer = inputs.writer()?;

    let mut outputs = inputs
        .via(io.line(Double::new))?
        .via(io.line(double))?
        .output();
    let mut reader = outputs.tee()?;
    io.add(outputs);

    std::thread::scope(|s| -> Result<(), Error> {
        let handle = io.start(s);

        for segment in ["first", "second"] {
            writer.push(Message::Data(1))?;
            writer.push(Message::Data(2))?;
            writer.push(Message::Flush(segment.into()))?;
            assert_eq!(reader.read()?, Message::Data(8));
            assert_eq!(reader.read()?, Message::Data(16));
            assert_eq!(reader.read()?, Message::Flush(segment.into()));
        }

        writer.close()?;
        assert!(matches!(handle.join(), Join::Ok));
        Ok(())
    })
}
