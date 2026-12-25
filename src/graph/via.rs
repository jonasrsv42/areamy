use crate::error::Error;
use crate::graph::{Edge, Message, Out};

mod downstream;

pub use downstream::Downstream;

/// [`Via`] gives a node to its downstream, which from then on owns it and takes its output. We get
/// the downstream back, so the graph reads in the direction the data flows.
///
/// ```ignore
/// let speech = mic.via(denoise)?.via(encoder)?;
/// ```
///
/// Since the node is moved it can only have one owner, so scheduling can't go in circles.
pub trait Via<DownstreamType>: Edge<Out> + Sized {
    fn via<DataType>(self, downstream: DownstreamType) -> Result<DownstreamType::Out, Error>
    where
        Self::Message: Message<Data = DataType>,
        DownstreamType: Downstream<Self>,
    {
        downstream.own(self)
    }
}

impl<UpstreamType: Edge<Out>, DownstreamType> Via<DownstreamType> for UpstreamType {}
