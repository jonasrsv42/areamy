use crate::error::Error;
use crate::graph::{Edge, Message, Out};

mod downstream;

pub use downstream::Downstream;

/// [`Via`] is the owning edge: `up.via(down)?` moves `up` into `down` and returns `down`
/// (work) or the resolved builder (poll).
///
/// Both ends are single-sided; name a side with [crate::At::at]. The data type is an
/// optional annotation: `up.via::<Frame>(down)?`.
///
/// Scheduling can't cycle: `up` is moved. Signals pass as-is, which is safe for the same reason.
pub trait Via<DownstreamType>: Edge<Out> + Sized {
    /// Moves this node into `downstream`, which schedules it and takes its output.
    fn via<DataType>(self, downstream: DownstreamType) -> Result<DownstreamType::Out, Error>
    where
        Self::Message: Message<Data = DataType>,
        DownstreamType: Downstream<Self>;
}

impl<UpstreamType: Edge<Out>, DownstreamType> Via<DownstreamType> for UpstreamType {
    fn via<DataType>(self, downstream: DownstreamType) -> Result<DownstreamType::Out, Error>
    where
        Self::Message: Message<Data = DataType>,
        DownstreamType: Downstream<Self>,
    {
        downstream.own(self)
    }
}
