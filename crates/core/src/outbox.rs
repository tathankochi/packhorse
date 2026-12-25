use uuid::Uuid;

use crate::{
    envelope::{EncodeError, Outgoing},
    message::Message,
    storage::Storage,
};

/// Stores messages in the database, as part of your transaction.
///
/// If the transaction is committed, a [`Relay`](crate::Relay) sends the messages. If it is
/// undone, they never existed.
#[derive(Debug, Clone)]
pub struct Outbox<S> {
    storage: S,
}

/// A message could not be stored in the outbox.
#[derive(Debug, thiserror::Error)]
pub enum OutboxError<E> {
    /// The message could not be turned into JSON.
    #[error(transparent)]
    Encode(#[from] EncodeError),
    /// The database failed.
    #[error("cannot store the message in the outbox: {0}")]
    Storage(#[source] E),
}

impl<S: Storage> Outbox<S> {
    /// An outbox in this database.
    pub fn new(storage: S) -> Self {
        Self { storage }
    }

    /// Stores an event: every endpoint that handles this type of message gets a copy. Returns
    /// the id of the message.
    pub fn publish<'a, M: Message>(
        &'a self,
        connection: &'a mut S::Connection,
        message: &M,
    ) -> impl Future<Output = Result<Uuid, OutboxError<S::Error>>> + Send + use<'a, M, S> {
        let outgoing = Outgoing::publish(message);
        async move { self.add(connection, outgoing?).await }
    }

    /// Stores a command: only the endpoint with this name gets it. Returns the id of the message.
    pub fn send<'a, M: Message>(
        &'a self,
        connection: &'a mut S::Connection,
        queue: &str,
        message: &M,
    ) -> impl Future<Output = Result<Uuid, OutboxError<S::Error>>> + Send + use<'a, M, S> {
        let outgoing = Outgoing::send(queue, message);
        async move { self.add(connection, outgoing?).await }
    }

    /// Stores a message that you prepared, for example with a key. Returns its id.
    pub async fn add(
        &self,
        connection: &mut S::Connection,
        message: Outgoing,
    ) -> Result<Uuid, OutboxError<S::Error>> {
        let parcel = message.into_parcel();
        self.storage
            .add(connection, &parcel)
            .await
            .map_err(OutboxError::Storage)?;
        Ok(parcel.id)
    }
}
