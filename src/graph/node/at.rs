use crate::graph::{Multiplicity, Node};

mod select;
mod select_mut;
mod select_ref;

pub use select::Select;
pub use select_mut::SelectMut;
pub use select_ref::SelectRef;

/// [`At`] picks one of the inputs or outputs of a node that has several. What we get back looks
/// like a node with only that one, so we can connect it as usual.
pub trait At: Sized {
    /// For when something else takes over the node, e.g. `router.at(Left).via(encoder)`.
    fn at<MultiplicityType: Multiplicity>(
        self,
        multiplicity: MultiplicityType,
    ) -> Select<Self, MultiplicityType> {
        Select::new(self, multiplicity)
    }

    /// For adding a connection to the node, e.g. `router.at_mut(Right).pushes(&noise)`.
    fn at_mut<MultiplicityType: Multiplicity>(
        &mut self,
        multiplicity: MultiplicityType,
    ) -> SelectMut<'_, Self, MultiplicityType> {
        SelectMut::new(self, multiplicity)
    }

    /// For getting a connection from the node, e.g. `speech.pushes(&merge.at_ref(Left))`.
    fn at_ref<MultiplicityType: Multiplicity>(
        &self,
        multiplicity: MultiplicityType,
    ) -> SelectRef<'_, Self, MultiplicityType> {
        SelectRef::new(self, multiplicity)
    }
}

// Bounded on the impl, so `&mut` bindings and guards autoderef to the node.
impl<NodeType: Node> At for NodeType {}

#[cfg(test)]
mod tests {
    use crate::biunion::Left;
    use crate::node::biunion::routine::tests::MockBiunion;
    use crate::node::line::routine::tests::MockLine;
    use crate::work::{Biunion, BiunionConstraint, Line, LineConstraint};
    use crate::{At, DefaultThread, Schedules, Tees, Trackable, Writes};
    use std::sync::Mutex;

    type Signal = Trackable<&'static str>;
    type TestLine = Line<'static, LineConstraint<usize, usize, Signal, DefaultThread, MockLine>>;
    type TestBiunion = Biunion<
        'static,
        BiunionConstraint<usize, usize, usize, Signal, DefaultThread, MockBiunion>,
    >;

    /// Endpoints resolve to the node through a `&mut` binding, as in a subgraph fn.
    #[test]
    fn endpoints_through_a_mut_binding() {
        fn wire(line: &mut TestLine, merge: &mut TestBiunion) {
            let _writer = line.writer::<usize>().unwrap();
            let _tee = line.tee::<usize>().unwrap();
            let _left = merge.at_ref(Left).writer::<usize>().unwrap();
            let up: TestLine = Line::of(MockLine::new());
            line.schedules(up).unwrap();
        }
        wire(
            &mut Line::of(MockLine::new()),
            &mut Biunion::of(MockBiunion::new()),
        );
    }

    /// Endpoints resolve to the node through a `MutexGuard`.
    #[test]
    fn endpoints_through_a_guard() {
        let line: Mutex<TestLine> = Mutex::new(Line::of(MockLine::new()));
        let _writer = line.lock().unwrap().writer::<usize>().unwrap();
        let _tee = line.lock().unwrap().tee::<usize>().unwrap();
        let up: TestLine = Line::of(MockLine::new());
        line.lock().unwrap().schedules(up).unwrap();
    }
}
