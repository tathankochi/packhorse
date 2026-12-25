use std::{fmt, future::Future, ops::DerefMut};

use uuid::Uuid;

use crate::{
    broker::BoxError,
    envelope::{Incoming, Outgoing},
    message::Message,
    outbox::{Outbox, OutboxError},
    storage::Storage,
};

/// Does the work for one type of message.
///
/// The handler runs inside a database transaction, which it reaches through the [`Context`].
/// What it writes there, the messages it publishes, and the note that this message was handled
/// are committed together or not at all. So when a message comes twice, or the program dies half
/// way, the work is still done exactly once.
///
/// This holds for the transaction only. A call to another system, such as an HTTP request, can
/// happen more than once.
pub trait Handler<M: Message, S: Storage>: Send + Sync + 'static {
    /// Handles a message. After an error everything is undone and the message is tried again.
    fn handle(
        &self,
        message: M,
        context: &mut Context<S>,
    ) -> impl Future<Output = HandlerResult> + Send;
}

/// What a [`Handler`] returns.
pub type HandlerResult = Result<(), HandlerError>;

/// Why a handler failed.
///
/// Every error turns into this with `?`, and the message is tried again. Use
/// [`permanent`](Self::permanent) when trying again cannot help.
pub struct HandlerError {
    source: BoxError,
    permanent: bool,
}

impl HandlerError {
    /// The message is put aside at once, without another attempt.
    pub fn permanent(error: impl Into<BoxError>) -> Self {
        Self {
            source: error.into(),
            permanent: true,
        }
    }

    /// The message is tried again. Useful for an error that is only a text.
    pub fn retry(error: impl Into<BoxError>) -> Self {
        Self {
            source: error.into(),
            permanent: false,
        }
    }

    pub(crate) fn is_permanent(&self) -> bool {
        self.permanent
    }
}

// `HandlerError` itself is not a `std::error::Error`, because then this would not be allowed.
impl<E: std::error::Error + Send + Sync + 'static> From<E> for HandlerError {
    fn from(error: E) -> Self {
        Self::retry(error)
    }
}

impl fmt::Display for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.source)?;
        let mut cause = self.source.source();
        while let Some(error) = cause {
            write!(f, ": {error}")?;
            cause = error.source();
        }
        Ok(())
    }
}

impl fmt::Debug for HandlerError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.source, f)
    }
}

/// What a handler can use while it works on a message.
#[derive(Debug)]
pub struct Context<S: Storage> {
    pub(crate) transaction: S::Transaction,
    outbox: Outbox<S>,
    incoming: Incoming,
    endpoint: String,
    attempt: u32,
}

impl<S: Storage> Context<S> {
    pub(crate) fn new(
        storage: S,
        transaction: S::Transaction,
        incoming: Incoming,
        endpoint: String,
        attempt: u32,
    ) -> Self {
        Self {
            transaction,
            outbox: Outbox::new(storage),
            incoming,
            endpoint,
            attempt,
        }
    }

    /// The connection with the open transaction. Do all database work of the handler here.
    pub fn db(&mut self) -> &mut S::Connection {
        self.transaction.deref_mut()
    }

    /// The message with its id and headers.
    pub fn incoming(&self) -> &Incoming {
        &self.incoming
    }

    /// Which attempt this is. The first one is 1. Counts anew when the program starts again.
    pub fn attempt(&self) -> u32 {
        self.attempt
    }

    /// Publishes an event when the handler succeeds. Returns the id of the message.
    pub fn publish<'a, M: Message>(
        &'a mut self,
        message: &M,
    ) -> impl Future<Output = Result<Uuid, OutboxError<S::Error>>> + Send + use<'a, M, S> {
        let outgoing = Outgoing::publish(message);
        async move { self.add(outgoing?).await }
    }

    /// Sends a command to one endpoint when the handler succeeds. Returns the id of the message.
    pub fn send<'a, M: Message>(
        &'a mut self,
        queue: &str,
        message: &M,
    ) -> impl Future<Output = Result<Uuid, OutboxError<S::Error>>> + Send + use<'a, M, S> {
        let outgoing = Outgoing::send(queue, message);
        async move { self.add(outgoing?).await }
    }

    /// Sends a message that you prepared, for example with a key, when the handler succeeds.
    /// Returns its id.
    pub async fn add(&mut self, message: Outgoing) -> Result<Uuid, OutboxError<S::Error>> {
        let message = message.caused_by(&self.incoming, &self.endpoint);
        self.outbox.add(self.transaction.deref_mut(), message).await
    }
}
