use crate::error::Error;
use crate::message::Message;
use crate::signal::{Origin, Trackable};
use core::ops::RangeBounds;

/// Read until our marker comes out the other end, and return the data in front of it.
///
/// If the graph has a fork or a cycle there can be copies of the marker still on their way when the
/// first one comes out. `handles` is how many may be alive, ours included, for us to call it done.
pub(super) fn collect_marked<DataType, OriginType: Origin>(
    mut read: impl FnMut() -> Result<Message<DataType, Trackable<OriginType>>, Error>,
    trackable: &Trackable<OriginType>,
    handles: impl RangeBounds<usize>,
) -> Result<Vec<DataType>, Error> {
    let mut datas = Vec::new();
    loop {
        match read()? {
            Message::Data(data) => datas.push(data),
            Message::Marker(back)
                if back == *trackable && handles.contains(&trackable.active()) =>
            {
                return Ok(datas);
            }
            _ => (),
        }
    }
}
