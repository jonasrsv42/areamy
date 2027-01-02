use crate::error::Error;
use crate::pull::Pullable;

impl<PullableType: Pullable + ?Sized> Pullable for Box<PullableType> {
    fn pull(&mut self) -> Result<Self::Message, Error> {
        self.as_mut().pull()
    }
}
