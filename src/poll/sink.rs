use crate::graph::{BoxAs, Closeable, Schedule, TryPushable};

/// Where a poll node pushes its output. Blocking on a full sink would stop the whole thread, so it
/// refuses instead. It wakes the waker we [Schedule]d with once there may be room, or when it
/// closes.
pub trait Sink: TryPushable + Closeable + Schedule {}
impl<T: TryPushable + Closeable + Schedule> Sink for T {}

/// Any [`Sink`], so that one node can push to sinks of different types.
pub type DynSink<'params, MessageType> = dyn Sink<Message = MessageType> + Send + Sync + 'params;

impl<'params, T> BoxAs<DynSink<'params, T::Message>> for T
where
    T: Sink + Send + Sync + 'params,
{
    fn box_as(self) -> Box<DynSink<'params, T::Message>> {
        Box::new(self)
    }
}

#[cfg(test)]
pub(crate) mod mock;

#[cfg(test)]
mod tests {
    use super::mock::ScheduleOnly;
    use super::*;
    use crate::edge::policy::FollowData;
    use crate::graph::TryPush;
    use crate::message::Message;
    use crate::wake::mock::noop_waker;
    use core::sync::atomic::Ordering;

    fn following(sink: &ScheduleOnly) -> Box<DynSink<'static, Message<usize>>> {
        FollowData::new(sink.clone()).box_as()
    }

    #[test]
    fn following_forwards_schedule_to_the_inner_sink() {
        let sink = ScheduleOnly::default();
        let mut edge = following(&sink);
        Schedule::schedule(&mut edge, noop_waker());
        assert_eq!(sink.schedules.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn following_drops_a_signal_before_data_on_try_push() {
        let sink = ScheduleOnly::default();
        let mut edge = following(&sink);
        // A signal before any data is dropped, then data goes through.
        assert_eq!(
            edge.try_push(Message::Flush("f".into())).unwrap(),
            TryPush::Pushed
        );
        assert_eq!(edge.try_push(Message::Data(1)).unwrap(), TryPush::Pushed);
        assert_eq!(*sink.items.lock().unwrap(), vec![Message::Data(1)]);
    }

    #[test]
    fn following_forwards_close() {
        let sink = ScheduleOnly::default();
        following(&sink).close().unwrap();
        assert!(sink.closed.load(Ordering::SeqCst));
    }
}
