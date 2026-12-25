use std::{error::Error, future::Future};

use crate::parcel::Parcel;

/// The system that carries messages between services, such as RabbitMQ.
pub trait Broker: Clone + Send + Sync + 'static {
    /// Messages for one endpoint.
    type Subscription: Subscription;

    /// Waits until the broker can be reached. Keeps trying for as long as it takes.
    fn ready(&self) -> impl Future<Output = ()> + Send;

    /// Sends a message and waits until the broker has stored it.
    fn send(&self, parcel: &Parcel) -> impl Future<Output = Result<(), SendError>> + Send;

    /// Makes sure that the queue of the endpoint exists and gets the messages it handles, and
    /// starts to receive.
    fn subscribe(
        &self,
        queue: &QueueSpec,
    ) -> impl Future<Output = Result<Self::Subscription, BoxError>> + Send;
}

/// Any error.
pub type BoxError = Box<dyn Error + Send + Sync>;

/// Why a message was not sent.
///
/// The difference matters. When a broker is down for an hour, that is not the fault of the
/// messages that wait: they must not run out of attempts and be put aside.
#[derive(Debug, thiserror::Error)]
pub enum SendError {
    /// The broker cannot be reached or does not answer. The message may even have arrived. This
    /// does not count as a failure of the message.
    #[error("the broker is unavailable: {0}")]
    Unavailable(#[source] BoxError),
    /// The broker works but does not take this message.
    #[error("the broker refused the message: {0}")]
    Refused(#[source] BoxError),
}

/// What an endpoint needs from the broker.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct QueueSpec {
    /// The name of the endpoint and of its queue.
    pub name: String,
    /// The names of the messages it wants.
    pub topics: Vec<String>,
    /// How many messages may be on their way or in work at the same time.
    pub prefetch: u16,
    /// Only one consumer gets messages at a time, others stand by.
    pub single_active: bool,
}

impl QueueSpec {
    /// A queue without topics.
    pub fn new(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            topics: Vec::new(),
            prefetch: 16,
            single_active: false,
        }
    }
}

/// Receives the messages of one queue.
///
/// When it ends, all messages that were not finished go back to their old places in the queue in
/// one step. The next subscription must not get later messages before them, or messages with the
/// same key would be handled out of order. This holds for [`close`](Self::close) as well as for a
/// subscription that is dropped, a lost connection and a program that is killed.
pub trait Subscription: Send {
    /// A received message.
    type Delivery: Delivery;

    /// The next message, or `None` when the connection is lost. Messages that were received but
    /// not finished come again then.
    fn next(&mut self) -> impl Future<Output = Option<Self::Delivery>> + Send;

    /// Ends the subscription, and waits until the broker knows it.
    fn close(self) -> impl Future<Output = ()> + Send;
}

/// A received message that the broker keeps until it is finished.
///
/// When it is dropped before that, the broker delivers it again once the subscription ends.
pub trait Delivery: Send + 'static {
    /// The bytes of the message.
    fn body(&self) -> &[u8];

    /// The key, if the sender set one.
    fn key(&self) -> Option<&str>;

    /// The message is done. The broker forgets it.
    fn finish(self) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Moves the message to a queue where people can look at it, and then finishes it.
    fn put_aside(self, why: &Aside) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Why an endpoint puts a message aside.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Aside {
    /// It could not be read, or its handler failed too often. Goes to the queue `NAME_error`.
    Failed {
        /// The last error.
        error: String,
    },
    /// The endpoint has no handler for it. Goes to the queue `NAME_skipped`.
    Skipped,
}

impl Aside {
    /// What is added to the name of the endpoint to get the name of the queue.
    pub fn suffix(&self) -> &'static str {
        match self {
            Self::Failed { .. } => "_error",
            Self::Skipped => "_skipped",
        }
    }
}
