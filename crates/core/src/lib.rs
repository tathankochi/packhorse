//! The parts of [packhorse](https://docs.rs/packhorse) that don't depend on a database or a
//! broker. Applications use the `packhorse` crate; this one is for those who add a database
//! ([`Storage`]) or a broker ([`Broker`]).

mod backoff;
mod broker;
mod endpoint;
mod envelope;
mod handler;
mod message;
mod outbox;
mod parcel;
mod relay;
mod running;
mod storage;

pub use backoff::Backoff;
pub use broker::{Aside, BoxError, Broker, Delivery, QueueSpec, SendError, Subscription};
pub use endpoint::Endpoint;
pub use envelope::{CONTENT_TYPE, DecodeError, EncodeError, Incoming, Outgoing};
pub use handler::{Context, Handler, HandlerError, HandlerResult};
pub use message::Message;
pub use outbox::{Outbox, OutboxError};
pub use parcel::{Destination, InvalidDestination, Parcel};
pub use relay::Relay;
pub use running::Running;
pub use storage::{Batch, Outcome, Storage, Stored, Waiter};

#[cfg(feature = "testing")]
pub mod testing;
