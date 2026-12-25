//! Bidi streaming integration test using an async closure as a routine.
//!
//! Demonstrates async connect → concurrent writer + reader via
//! [areamy::poll::try_join], with flush triggering half-close and
//! reconnect per segment.

use areamy::error::Error;
use areamy::poll;
use areamy::poll::future::{Input, Receiver, Sender};
use areamy::poll::try_join;
use areamy::sync;
use areamy::work::Line;
use areamy::{Closeable, DefaultThread, Message, Pushable, Pushes, Streams, ThreadBundle, Writes};
use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

areamy::thread_id!(IoThread);

// ============================================================
// Fake I/O primitives
// ============================================================

/// Simulates a real I/O operation: first poll returns Pending and fires
/// the waker (like OS registering interest), second poll returns Ready.
struct ImmediateFut<T> {
    value: Option<T>,
    polled_once: bool,
}

impl<T> ImmediateFut<T> {
    fn new(value: T) -> Self {
        Self {
            value: Some(value),
            polled_once: false,
        }
    }
}

impl<T: Unpin> Future for ImmediateFut<T> {
    type Output = T;

    fn poll(mut self: Pin<&mut Self>, cx: &mut core::task::Context<'_>) -> core::task::Poll<T> {
        if !self.polled_once {
            self.polled_once = true;
            cx.waker().wake_by_ref();
            core::task::Poll::Pending
        } else {
            core::task::Poll::Ready(self.value.take().unwrap())
        }
    }
}

/// Fake socket with async API mimicking real network I/O.
#[derive(Clone)]
struct FakeSocket {
    buffer: Rc<RefCell<VecDeque<usize>>>,
    closed: Rc<RefCell<bool>>,
}

impl FakeSocket {
    fn connect(_addr: &str) -> ImmediateFut<Self> {
        ImmediateFut::new(Self {
            buffer: Rc::new(RefCell::new(VecDeque::new())),
            closed: Rc::new(RefCell::new(false)),
        })
    }

    fn write(&self, val: usize) -> ImmediateFut<()> {
        self.buffer.borrow_mut().push_back(val);
        ImmediateFut::new(())
    }

    fn read(&self) -> SocketReadFut {
        SocketReadFut {
            socket: self.clone(),
            polled_once: false,
        }
    }

    fn half_close(&self) -> ImmediateFut<()> {
        *self.closed.borrow_mut() = true;
        ImmediateFut::new(())
    }
}

struct SocketReadFut {
    socket: FakeSocket,
    polled_once: bool,
}

impl Future for SocketReadFut {
    type Output = Option<usize>;

    fn poll(
        mut self: Pin<&mut Self>,
        cx: &mut core::task::Context<'_>,
    ) -> core::task::Poll<Option<usize>> {
        if !self.polled_once {
            self.polled_once = true;
            cx.waker().wake_by_ref();
            return core::task::Poll::Pending;
        }

        match self.socket.buffer.borrow_mut().pop_front() {
            Some(item) => core::task::Poll::Ready(Some(item)),
            None if *self.socket.closed.borrow() => core::task::Poll::Ready(None),
            None => core::task::Poll::Pending,
        }
    }
}

// ============================================================
// Sync Double
// ============================================================

struct Double {
    output: VecDeque<usize>,
}

impl Double {
    fn new() -> Self {
        Self {
            output: VecDeque::new(),
        }
    }
}

impl areamy::Send<usize> for Double {
    fn send(&mut self, message: usize) -> Result<(), Error> {
        self.output.push_back(message * 2);
        Ok(())
    }
}

impl areamy::Next<usize> for Double {
    fn next(&mut self) -> Result<Option<usize>, Error> {
        Ok(self.output.pop_front())
    }
}

impl areamy::Flush for Double {
    fn flush(&mut self) -> Result<(), Error> {
        Ok(())
    }
}

impl areamy::LineRoutine<usize, usize> for Double {}

// ============================================================
// Test
// ============================================================

/// Bidi streaming: connect → writer + reader via try_join → half-close on flush.
/// Multi-segment: flush resets the future, reconnects.
#[test]
fn bidi_with_join() -> Result<(), Error> {
    let mut inputs = Line::of(Double::new());
    let mut writer = inputs.writer()?;

    let mut async_thread = poll::Thread::<IoThread>::new();

    let session = |input: Receiver<_>, output: Sender<_>| async move {
        let socket = FakeSocket::connect("fake://server").await;

        let writer = async {
            while let Input::Data(value) = input.recv().await? {
                socket.write(value * 3).await;
            }
            socket.half_close().await;
            Ok(())
        };
        let reader = async {
            while let Some(value) = socket.read().await {
                output.send(value + 1).await?;
            }
            Ok(())
        };

        try_join(writer, reader).await.map(drop)
    };

    let mut session = async_thread.line(session).input().output();
    inputs.pushes(&session)?;

    let outputs = sync::Receiver::new();
    session.pushes(&outputs)?;

    async_thread.add(session);

    let sync_thread = inputs.stream::<DefaultThread>();

    let mut bundle = ThreadBundle::new();
    bundle.add(sync_thread).add(async_thread);

    std::thread::scope(|s| -> Result<(), Error> {
        let handle = bundle.start(s);

        // 5 → Double → 10 → writer(×3) → 30 → reader(+1) → 31
        writer.push(Message::Data(5))?;
        writer.push(Message::Data(2))?;
        writer.push(Message::Flush("s1".into()))?;

        assert_eq!(outputs.read_front()?, Message::Data(31));
        assert_eq!(outputs.read_front()?, Message::Data(13)); // 2→4→12→13
        assert_eq!(outputs.read_front()?, Message::Flush("s1".into()));

        // Second segment — future recreated, new socket
        writer.push(Message::Data(1))?;
        writer.push(Message::Flush("s2".into()))?;

        assert_eq!(outputs.read_front()?, Message::Data(7)); // 1→2→6→7
        assert_eq!(outputs.read_front()?, Message::Flush("s2".into()));

        writer.close()?;
        let errors = handle.join().errors();
        assert!(errors.is_empty());
        Ok(())
    })
}
