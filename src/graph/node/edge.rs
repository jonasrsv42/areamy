use crate::graph::{Message, Multiplicity, Unary};
use core::marker::PhantomData;

/// [`Edge`] tells what [Message] goes in or out of a node. A node with one input and two outputs
/// implements it three times.
///
/// This lets the compiler check that two nodes fit together when we connect them.
///
/// ```
/// # use areamy::{Message, bifurcation::{Left, Right}, graph::{Edge, In, Out}};
/// # struct Router;
/// impl Edge<In> for Router { type Message = Message<Vec<u8>>; }
/// impl Edge<Out<Left>> for Router { type Message = Message<String>; }
/// impl Edge<Out<Right>> for Router { type Message = Message<f32>; }
/// ```
#[diagnostic::on_unimplemented(
    message = "`{Self}` holds no message at `{IdType}`",
    note = "a node with several inputs or outputs holds one at each: name it, `node.at(Multiplicity)`",
    note = "a node type of your own names it: `impl Edge<{IdType}> for MyNode {{ type Message = ..; }}`"
)]
pub trait Edge<IdType> {
    type Message: Message;
}

impl<IdType, NodeType: Edge<IdType> + ?Sized> Edge<IdType> for Box<NodeType> {
    type Message = NodeType::Message;
}

/// An input of a node. A node with two of them has e.g. `In<Left>` and `In<Right>`.
pub struct In<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);

/// An output of a node. A node with two of them has e.g. `Out<Left>` and `Out<Right>`.
pub struct Out<SideType: Multiplicity = Unary>(PhantomData<fn() -> SideType>);

/// Never run, the compiler checks it. Every input and output has a type of its own here, so that
/// mixing up two of them doesn't compile. With the mocks it would, since they use `usize`
/// everywhere.
#[cfg(test)]
#[expect(dead_code)]
mod tests {
    use super::{Edge, In, Out};
    use crate::graph::Select;
    use crate::message::Message;
    use crate::node::{bifurcation, biunion, line};
    use crate::poll::{self, InputKind, OutputKind};
    use crate::pull::Pullable;
    use crate::work::{Bifurcation, Biunion, Line, Pulled};

    fn holds<NodeType, IdType, MessageType>()
    where
        NodeType: Edge<IdType, Message = MessageType>,
    {
    }

    fn line_ends<T: line::work::Types>() {
        holds::<Box<Line<'_, T>>, In, Message<T::In, T::Signal>>();
        holds::<Box<Line<'_, T>>, Out, Message<T::Out, T::Signal>>();
    }

    fn bifurcation_ends<T: bifurcation::work::Types>() {
        use bifurcation::{Left, Right};
        holds::<Bifurcation<'_, T>, In, Message<T::In, T::Signal>>();
        holds::<Select<Bifurcation<'_, T>, Left>, Out, Message<T::Left, T::Signal>>();
        holds::<Select<Bifurcation<'_, T>, Right>, Out, Message<T::Right, T::Signal>>();
    }

    fn biunion_ends<T: biunion::work::Types>() {
        use biunion::{Left, Right};
        holds::<Select<Biunion<'_, T>, Left>, In, Message<T::Left, T::Signal>>();
        holds::<Select<Biunion<'_, T>, Right>, In, Message<T::Right, T::Signal>>();
        holds::<Biunion<'_, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn poll_line_ends<'params, I: InputKind, O: OutputKind, T>()
    where
        T: line::poll::types::Types<'params>,
    {
        holds::<poll::Line<'params, I, O, T>, In, Message<T::In, T::Signal>>();
        holds::<poll::Line<'params, I, O, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn poll_biunion_ends<'params, L: InputKind, R: InputKind, O: OutputKind, T>()
    where
        T: biunion::poll::types::Types<'params>,
    {
        use biunion::{Left, Right};
        holds::<Select<poll::Biunion<'params, L, R, O, T>, Left>, In, Message<T::Left, T::Signal>>(
        );
        holds::<Select<poll::Biunion<'params, L, R, O, T>, Right>, In, Message<T::Right, T::Signal>>(
        );
        holds::<poll::Biunion<'params, L, R, O, T>, Out, Message<T::Out, T::Signal>>();
    }

    fn pulled_end<PullableType: Pullable>() {
        holds::<Pulled<'_, PullableType>, Out, PullableType::Message>();
    }
}
