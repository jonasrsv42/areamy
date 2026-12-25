//! The read loop shared by the `Io` types.

use crate::error::Error;
use crate::message::Message;
use crate::signal::{Origin, Trackable};
use core::ops::RangeBounds;

/// Reads until the marker `trackable` is back with a count of live handles within `handles`, and
/// returns the data that came before it. Other signals are skipped.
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
