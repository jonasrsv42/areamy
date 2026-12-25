use crate::node::{biunion, routine};

/// A [LineRoutine](crate::LineRoutine) with two inputs. Data comes one message at a time from
/// either side, so if you need one of each keep the first until the other arrives.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not a biunion routine from (`{LeftType}`, `{RightType}`) to `{OutType}`",
    note = "needs the supertraits of `BiunionRoutine` and an explicit `impl BiunionRoutine<{LeftType}, {RightType}, {OutType}> for {Self}`"
)]
pub trait BiunionRoutine<LeftType, RightType, OutType>:
    Send
    + routine::Send<LeftType, biunion::Left>
    + routine::Send<RightType, biunion::Right>
    + routine::Next<OutType>
    + routine::Flush
where
    OutType: Clone,
{
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use crate::error::Error;
    use alloc::collections::VecDeque;

    pub struct MockBiunion {
        pub shared_state: usize,
        pub output: VecDeque<usize>,
    }

    impl MockBiunion {
        pub fn new() -> Self {
            MockBiunion {
                shared_state: 0,
                output: VecDeque::new(),
            }
        }
    }

    impl crate::Send<usize, biunion::Left> for MockBiunion {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.output.push_back(message * 2 + self.shared_state);

            self.shared_state += 1;

            Ok(())
        }
    }

    impl crate::Send<usize, biunion::Right> for MockBiunion {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.output.push_back(message * 3 + self.shared_state);

            self.shared_state += 1;

            Ok(())
        }
    }

    impl crate::Next<usize> for MockBiunion {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            Ok(self.output.pop_front())
        }
    }

    impl crate::Flush for MockBiunion {
        fn flush(&mut self) -> Result<(), Error> {
            self.shared_state = 0;
            Ok(())
        }
    }

    impl BiunionRoutine<usize, usize, usize> for MockBiunion {}

    /// Passes both sides through unchanged; holds until `wait` have arrived or a flush, then
    /// stays open.
    pub struct HoldBiunion {
        out: VecDeque<usize>,
        wait: usize,
        release: bool,
    }

    impl HoldBiunion {
        pub fn new(wait: usize) -> Self {
            HoldBiunion {
                out: VecDeque::new(),
                wait,
                release: false,
            }
        }

        fn hold(&mut self, message: usize) {
            self.out.push_back(message);
            self.release |= self.out.len() >= self.wait;
        }
    }

    impl crate::Send<usize, biunion::Left> for HoldBiunion {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.hold(message);
            Ok(())
        }
    }

    impl crate::Send<usize, biunion::Right> for HoldBiunion {
        fn send(&mut self, message: usize) -> Result<(), Error> {
            self.hold(message);
            Ok(())
        }
    }

    impl crate::Next<usize> for HoldBiunion {
        fn next(&mut self) -> Result<Option<usize>, Error> {
            if !self.release {
                return Ok(None);
            }
            Ok(self.out.pop_front())
        }
    }

    impl crate::Flush for HoldBiunion {
        fn flush(&mut self) -> Result<(), Error> {
            self.release = true;
            Ok(())
        }
    }

    impl BiunionRoutine<usize, usize, usize> for HoldBiunion {}
}
