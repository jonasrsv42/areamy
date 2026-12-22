use crate::graph::Outlet;

impl<OutletType: Outlet + ?Sized> Outlet for Box<OutletType> {
    type Message = OutletType::Message;
}
