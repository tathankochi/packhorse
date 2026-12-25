//! RabbitMQ transport for [packhorse](https://docs.rs/packhorse).
//!
//! Exchanges and queues are laid out the way MassTransit does it, so that both can take part in
//! the same conversation:
//!
//! - Each type of message has a fanout exchange with its name.
//! - Each endpoint has a queue, and a fanout exchange with the same name that leads to it. The
//!   exchanges of the messages it handles lead to that one.
//! - Messages that failed go to the queue `NAME_error`, messages without a handler to
//!   `NAME_skipped`.

mod link;
mod receive;
mod send;

use std::{str::FromStr, sync::Arc, time::Duration};

use lapin::{ErrorKind, types::ShortString, uri::AMQPUri};
use packhorse_core::{Backoff, BoxError, Broker, Parcel, QueueSpec, SendError};
use tokio::time::sleep;
use tracing::{info, warn};

pub use receive::{RabbitDelivery, RabbitSubscription};

use link::Link;

/// The AMQP header with the key of a message.
const KEY_HEADER: &str = "packhorse-key";

/// RabbitMQ, version 4 or later.
///
/// Connects when it is first used and connects again when the connection is lost. Clones share
/// two connections, one to send and one to receive.
#[derive(Clone, Debug)]
pub struct RabbitMq {
    shared: Arc<Shared>,
}

#[derive(Debug)]
struct Shared {
    /// To send. Separate, because RabbitMQ stops reading from a connection that sends too fast,
    /// and that must not keep back the messages that are finished.
    sending: Link,
    receiving: Link,
    settings: Settings,
}

#[derive(Clone, Debug)]
struct Settings {
    delivery_limit: u32,
    masstransit_queues: bool,
}

/// The text is not an address such as `amqp://user:password@host:5672/vhost`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidAddress(String);

impl std::error::Error for InvalidAddress {}

impl std::fmt::Display for InvalidAddress {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "not an address of a RabbitMQ server: {}", self.0)
    }
}

impl RabbitMq {
    /// Uses the server at this address, for example `amqp://user:password@host:5672/vhost`. Does
    /// not connect yet.
    pub fn new(address: &str) -> Result<Self, InvalidAddress> {
        let uri = AMQPUri::from_str(address).map_err(|error| InvalidAddress(error.to_string()))?;
        Ok(Self {
            shared: Arc::new(Shared {
                sending: Link::new(uri.clone(), "packhorse (sending)"),
                receiving: Link::new(uri, "packhorse (receiving)"),
                settings: Settings {
                    delivery_limit: 20,
                    masstransit_queues: false,
                },
            }),
        })
    }

    /// How often RabbitMQ delivers a message that is never finished, for example because it
    /// makes the program crash, before it moves the message to the queue `NAME_error`. The
    /// default is 20. Only has an effect when the queue is created.
    pub fn delivery_limit(self, deliveries: u32) -> Self {
        self.change(|settings| settings.delivery_limit = deliveries)
    }

    /// Creates new queues the way MassTransit does it when nothing is configured: classic queues
    /// without any settings. Then .NET services can send to `queue:NAME`, and one of them can
    /// take over the queue.
    ///
    /// The price is that only one server has the messages, and that a message that makes the
    /// program crash is delivered again and again, because classic queues have no
    /// [limit](Self::delivery_limit). Queues that exist are always used as they are, and
    /// endpoints that work in order always need a queue of the other kind.
    pub fn masstransit_queues(self) -> Self {
        self.change(|settings| settings.masstransit_queues = true)
    }

    fn change(self, change: impl FnOnce(&mut Settings)) -> Self {
        let mut settings = self.shared.settings.clone();
        change(&mut settings);
        Self {
            shared: Arc::new(Shared {
                sending: self.shared.sending.fresh(),
                receiving: self.shared.receiving.fresh(),
                settings,
            }),
        }
    }
}

impl Broker for RabbitMq {
    type Subscription = RabbitSubscription;

    async fn ready(&self) {
        let backoff = Backoff::new(Duration::from_millis(250), Duration::from_secs(15));
        let mut failures = 0;
        while let Err(error) = self.shared.sending.channel().await {
            failures += 1;
            let retry_in = backoff.delay(failures);
            warn!(%error, ?retry_in, "cannot connect to RabbitMQ");
            sleep(retry_in).await;
        }
        if failures > 0 {
            info!("connected to RabbitMQ");
        }
    }

    async fn send(&self, parcel: &Parcel) -> Result<(), SendError> {
        send::send(&self.shared.sending, parcel).await
    }

    async fn subscribe(&self, queue: &QueueSpec) -> Result<RabbitSubscription, BoxError> {
        receive::subscribe(&self.shared, queue).await
    }
}

/// Why something did not work.
#[derive(Debug)]
enum Problem {
    /// The connection is lost.
    Lost(BoxError),
    /// The server closed the channel, or it was closed because of something else on it.
    Channel(BoxError),
    /// The server is fine, but this cannot be done.
    Refused(BoxError),
}

impl From<lapin::Error> for Problem {
    fn from(error: lapin::Error) -> Self {
        match error.kind() {
            ErrorKind::SerialisationError(_) => Self::Refused(error.into()),
            ErrorKind::InvalidChannel(_) | ErrorKind::InvalidChannelState(..) => {
                Self::Channel(error.into())
            }
            _ if error.is_amqp_soft_error() => Self::Channel(error.into()),
            _ => Self::Lost(error.into()),
        }
    }
}

impl From<Problem> for BoxError {
    fn from(problem: Problem) -> Self {
        let (Problem::Lost(error) | Problem::Channel(error) | Problem::Refused(error)) = problem;
        error
    }
}

/// Names in AMQP are limited to 255 bytes.
fn short(text: &str) -> Result<ShortString, Problem> {
    ShortString::try_new(text).map_err(|error| Problem::Refused(error.into()))
}
