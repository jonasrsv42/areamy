use crate::error::Error;
use crate::graph::{Get, Multiplicity};

impl<ConnectionType: ?Sized, MultiplicityType: Multiplicity, GetType>
    Get<ConnectionType, MultiplicityType> for Box<GetType>
where
    GetType: ?Sized + Get<ConnectionType, MultiplicityType>,
{
    fn get(&self) -> Result<Box<ConnectionType>, Error> {
        Get::get(self.as_ref())
    }
}
