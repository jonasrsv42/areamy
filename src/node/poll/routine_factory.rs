/// Creates a routine on the thread that will run it. The factory has to cross threads but the
/// routine does not, so it is free to use an `Rc`.
///
/// Usually that is just the constructor, as in `thread.line(MyRoutine::new)`.
///
/// # Contract
///
/// A node only does something when it is woken, so if you write a routine by hand every wait needs
/// a wake. A missing one is a deadlock.
///
/// - Have output? Wake `output`, otherwise nobody calls [Next](crate::Next).
/// - Full? Never block. Return [Accept::Full](crate::Accept::Full) and wake `input` once when there
///   is room, then the node tries the same message again. Taking your output or finishing your work
///   has to make that room, since that input gives you nothing more until then.
/// - Waiting for something else, like I/O or a timer? Hand it the waker of `work`. New input alone
///   does not poll you. If [Poll](crate::Poll) has to handle it, wake `work` from
///   [TrySend](crate::TrySend).
/// - Waiting for room in your output? [Next](crate::Next) makes the room, so wake `work` there.
/// - Flushed? Accept it even when full. You are polled once after it. Return `Ready` when
///   everything is produced, and if that takes longer make sure `work` is woken again.
/// - Not flushed? Then `Ready` is a fatal error, so return `Pending`.
/// - Never return [Closed](crate::error::ErrorKind::Closed), since the node decides when it ends.
///   From [TrySend](crate::TrySend) or [Poll](crate::Poll) it is a fatal error, from
///   [Next](crate::Next) the node ends as if all was well and what it has not sent is lost, and
///   from [Flush](crate::Flush) the thread hangs.
///
/// Too many rules? Use an `async fn`, it keeps all of them for you.
pub trait RoutineFactory<'params, WakersType>: Send + 'params {
    type Routine: 'params;
    fn create(self, wakers: WakersType) -> Self::Routine;
}

impl<'params, WakersType, F, R> RoutineFactory<'params, WakersType> for F
where
    F: FnOnce(WakersType) -> R + Send + 'params,
    R: 'params,
{
    type Routine = R;
    fn create(self, wakers: WakersType) -> R {
        self(wakers)
    }
}
