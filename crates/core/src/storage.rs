use std::{error::Error, future::Future, ops::DerefMut, time::Duration};

use uuid::Uuid;

use crate::parcel::Parcel;

/// A database that holds the outbox and the inbox, next to the data of the application.
///
/// Messages wait in *lanes*. All messages with the same key are in one lane, and one relay at a
/// time owns a lane, for a limited time. This is what keeps messages with the same key in order.
///
/// To add a database, implement this trait and run the checks in `packhorse_core::testing` (the
/// `testing` feature) against it.
pub trait Storage: Clone + Send + Sync + 'static {
    /// A connection that may be inside a transaction.
    type Connection: Send;
    /// An open transaction. Dropping it undoes everything that was done in it.
    type Transaction: DerefMut<Target = Self::Connection> + Send;
    /// Waits for new messages.
    type Waiter: Waiter;
    /// What can go wrong.
    type Error: Error + Send + Sync + 'static;

    /// Opens a transaction.
    fn begin(&self) -> impl Future<Output = Result<Self::Transaction, Self::Error>> + Send;

    /// Makes everything that was done in the transaction permanent.
    fn commit(tx: Self::Transaction) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Stores a message in the outbox. It becomes visible to relays when the transaction of the
    /// connection is committed.
    fn add(
        &self,
        connection: &mut Self::Connection,
        parcel: &Parcel,
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Takes lanes that have messages due and that no one owns, and returns at most `limit`
    /// messages from them. The caller owns the lanes for the length of the `lease`.
    ///
    /// Messages with the same key come in the order in which they were stored, without a gap. A
    /// message is left out while an earlier one with the same key waits for its next attempt.
    fn claim(
        &self,
        limit: u32,
        lease: Duration,
    ) -> impl Future<Output = Result<Option<Batch>, Self::Error>> + Send;

    /// Records what happened to the messages of a batch and gives its lanes back.
    ///
    /// Messages without an outcome stay as they are. A failure is only recorded for lanes that
    /// the claim still owns; a message that was sent is removed in any case.
    fn settle(
        &self,
        claim: Uuid,
        outcomes: &[(i64, Outcome)],
    ) -> impl Future<Output = Result<(), Self::Error>> + Send;

    /// Something that can wait for new messages.
    fn waiter(&self) -> Self::Waiter;

    /// Notes in the inbox that the endpoint handles this message, as part of the transaction.
    /// Returns `false` when it was handled before.
    ///
    /// While another open transaction has noted the same message, this waits for its end.
    fn first_time(
        &self,
        connection: &mut Self::Connection,
        endpoint: &str,
        message: Uuid,
    ) -> impl Future<Output = Result<bool, Self::Error>> + Send;

    /// Forgets the messages that the endpoint handled longer ago than `age`. Returns how many.
    fn forget(
        &self,
        endpoint: &str,
        age: Duration,
    ) -> impl Future<Output = Result<u64, Self::Error>> + Send;
}

/// Waits for new messages in the outbox.
pub trait Waiter: Send {
    /// Returns when there may be new messages, or after `at_most`.
    fn wait(&mut self, at_most: Duration) -> impl Future<Output = ()> + Send;
}

/// Messages that a relay took from the outbox.
#[derive(Debug, Clone)]
pub struct Batch {
    /// The proof of ownership, different for each batch.
    pub claim: Uuid,
    /// The messages, in the order in which they were stored.
    pub messages: Vec<Stored>,
}

/// A message in the outbox.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Stored {
    /// The place in the outbox.
    pub seq: i64,
    /// How often the broker refused this message.
    pub failures: u32,
    /// The message.
    pub parcel: Parcel,
}

/// What happened to a message that a relay tried to send.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Outcome {
    /// The broker has it. It leaves the outbox.
    Sent,
    /// The broker refused it. It stays, and is due again after the pause.
    Failed {
        /// How long to wait before the next attempt.
        retry_in: Duration,
        /// The reason, for people who look into it.
        error: String,
    },
    /// The broker refused it too often. It is put aside, and the messages behind it go on.
    Dead {
        /// The reason, for people who look into it.
        error: String,
    },
}
