use crate::graph::{Add, Edge, Multiplicity, Out, Outlet, Unary};

/// [`Outputs`] tells what type of sink a node pushes its output into. When we connect the output to
/// another node this is what we [Get](crate::graph::Get) from it.
#[diagnostic::on_unimplemented(
    message = "`{Self}` can't be pushed from here",
    label = "no such open output",
    note = "pushing needs one open output: name one of several by `node.at_mut(Multiplicity)` (`at` moves the node), or open it, e.g. by `.output()`"
)]
pub trait Outputs<MultiplicityType: Multiplicity = Unary>:
    Edge<Out<MultiplicityType>> + Add<Self::Sink, MultiplicityType>
{
    type Sink: Outlet<Message = Self::Message> + ?Sized;
}

impl<MultiplicityType: Multiplicity, OutputsType> Outputs<MultiplicityType> for Box<OutputsType>
where
    OutputsType: ?Sized + Outputs<MultiplicityType>,
{
    type Sink = OutputsType::Sink;
}
