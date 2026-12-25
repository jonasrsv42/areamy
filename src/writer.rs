//! Writers are how data gets into a graph, and closing them is how we shut it down.
//!
//! A close travels behind the data. When the last writer into a node has closed, or was dropped,
//! the node still gets everything that was written and only then
//! [Closed](crate::error::ErrorKind::Closed). It then closes too, and so on downstream until a
//! thread has no nodes left and exits.
//!
//! ```
//! use areamy::{Message, sync::Receiver};
//!
//! let rx = Receiver::<Message<i32>>::new();
//! let mut tx = rx.sender();
//! tx.push_back(Message::Data(1)).unwrap();
//! tx.close().unwrap();
//!
//! assert_eq!(rx.read_front().unwrap(), Message::Data(1));
//! assert!(rx.read_front().unwrap_err().is_closed());
//! ```

pub mod pull;
pub mod work;
