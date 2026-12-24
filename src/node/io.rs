//! The read loop shared by the `Io` types.

use crate::error::Error;
use crate::message::Message;
use crate::signal::Origin;

/// Reads until `is_end` accepts a signal, and returns the data that came before it. Other
/// signals are skipped.
pub(super) fn collect_until<DataType, SignalType: Origin>(
    mut read: impl FnMut() -> Result<Message<DataType, SignalType>, Error>,
    is_end: impl Fn(&Message<DataType, SignalType>) -> bool,
) -> Result<Vec<DataType>, Error> {
    let mut datas = Vec::new();
    loop {
        match read()? {
            Message::Data(data) => datas.push(data),
            signal if is_end(&signal) => return Ok(datas),
            _ => (),
        }
    }
}
