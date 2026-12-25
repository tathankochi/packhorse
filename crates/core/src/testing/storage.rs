use std::{
    collections::{BTreeMap, HashMap, HashSet},
    convert::Infallible,
    ops::{Deref, DerefMut},
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use tokio::{
    sync::Notify,
    time::{Instant, timeout},
};
use uuid::Uuid;

use crate::{
    parcel::Parcel,
    storage::{Batch, Outcome, Storage, Stored, Waiter},
};

/// The storage in memory cannot fail.
pub type MemoryError = Infallible;

/// A storage in memory that behaves like a database: what happens in a transaction is seen by
/// others after the commit, or never.
///
/// Clones share the same content.
#[derive(Debug, Clone, Default)]
pub struct MemoryStorage {
    shared: Arc<Shared>,
}

#[derive(Debug, Default)]
struct Shared {
    data: Mutex<Data>,
    new_message: Notify,
    inbox_freed: Notify,
}

#[derive(Debug, Default)]
struct Data {
    next_seq: i64,
    outbox: BTreeMap<i64, Row>,
    dead: Vec<(Parcel, String)>,
    lanes: HashMap<String, Lane>,
    inbox: HashMap<(String, Uuid), Instant>,
    /// What open transactions have noted in the inbox.
    inbox_open: HashSet<(String, Uuid)>,
    journal: Vec<String>,
}

#[derive(Debug)]
struct Row {
    parcel: Parcel,
    failures: u32,
    due: Instant,
}

impl Row {
    /// Every key has its own lane here, and so does every message without a key.
    fn lane(&self) -> String {
        match &self.parcel.key {
            Some(key) => format!("key {key}"),
            None => format!("id {}", self.parcel.id),
        }
    }
}

#[derive(Debug)]
struct Lane {
    claim: Uuid,
    until: Instant,
}

impl MemoryStorage {
    /// An empty storage.
    pub fn new() -> Self {
        Self::default()
    }

    fn data(&self) -> MutexGuard<'_, Data> {
        self.shared
            .data
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// What handlers wrote with [`MemoryConnection::write`], in the order of the commits.
    pub fn journal(&self) -> Vec<String> {
        self.data().journal.clone()
    }

    /// The messages that wait in the outbox.
    pub fn outbox(&self) -> Vec<Parcel> {
        self.data()
            .outbox
            .values()
            .map(|row| row.parcel.clone())
            .collect()
    }

    /// The messages that the broker refused too often, with the last error.
    pub fn dead(&self) -> Vec<(Parcel, String)> {
        self.data().dead.clone()
    }
}

/// A connection to a [`MemoryStorage`]. Changes wait here until the commit.
#[derive(Debug)]
pub struct MemoryConnection {
    storage: MemoryStorage,
    parcels: Vec<Parcel>,
    inbox: Vec<(String, Uuid)>,
    journal: Vec<String>,
}

impl MemoryConnection {
    /// Writes a line that stands for a change in the database of the application.
    pub fn write(&mut self, line: impl Into<String>) {
        self.journal.push(line.into());
    }
}

impl Drop for MemoryConnection {
    fn drop(&mut self) {
        let mut data = self.storage.data();
        for noted in &self.inbox {
            data.inbox_open.remove(noted);
        }
        drop(data);
        self.storage.shared.inbox_freed.notify_waiters();
    }
}

/// An open transaction of a [`MemoryStorage`].
#[derive(Debug)]
pub struct MemoryTransaction(MemoryConnection);

impl Deref for MemoryTransaction {
    type Target = MemoryConnection;

    fn deref(&self) -> &MemoryConnection {
        &self.0
    }
}

impl DerefMut for MemoryTransaction {
    fn deref_mut(&mut self) -> &mut MemoryConnection {
        &mut self.0
    }
}

/// Waits for new messages in a [`MemoryStorage`].
#[derive(Debug)]
pub struct MemoryWaiter(Arc<Shared>);

impl Waiter for MemoryWaiter {
    async fn wait(&mut self, at_most: Duration) {
        let _ = timeout(at_most, self.0.new_message.notified()).await;
    }
}

impl Storage for MemoryStorage {
    type Connection = MemoryConnection;
    type Transaction = MemoryTransaction;
    type Waiter = MemoryWaiter;
    type Error = MemoryError;

    async fn begin(&self) -> Result<MemoryTransaction, MemoryError> {
        Ok(MemoryTransaction(MemoryConnection {
            storage: self.clone(),
            parcels: Vec::new(),
            inbox: Vec::new(),
            journal: Vec::new(),
        }))
    }

    async fn commit(mut tx: MemoryTransaction) -> Result<(), MemoryError> {
        let storage = tx.storage.clone();
        let mut data = storage.data();
        let now = Instant::now();
        for parcel in tx.parcels.drain(..) {
            data.next_seq += 1;
            let seq = data.next_seq;
            data.outbox.insert(
                seq,
                Row {
                    parcel,
                    failures: 0,
                    due: now,
                },
            );
        }
        for noted in &tx.inbox {
            data.inbox.insert(noted.clone(), now);
        }
        data.journal.append(&mut tx.journal);
        drop(data);
        storage.shared.new_message.notify_one();
        Ok(())
    }

    async fn add(
        &self,
        connection: &mut MemoryConnection,
        parcel: &Parcel,
    ) -> Result<(), MemoryError> {
        connection.parcels.push(parcel.clone());
        Ok(())
    }

    async fn claim(&self, limit: u32, lease: Duration) -> Result<Option<Batch>, MemoryError> {
        let mut data = self.data();
        let data = &mut *data;
        let now = Instant::now();
        data.lanes.retain(|_, lane| lane.until > now);
        let claim = Uuid::new_v4();
        let mut messages = Vec::new();
        let mut blocked = HashSet::new();
        for (&seq, row) in &data.outbox {
            let lane = row.lane();
            if blocked.contains(&lane) {
                continue;
            }
            if data
                .lanes
                .get(&lane)
                .is_some_and(|lane| lane.claim != claim)
                || row.due > now
                || messages.len() == limit as usize
            {
                blocked.insert(lane);
                continue;
            }
            data.lanes.insert(
                lane,
                Lane {
                    claim,
                    until: now + lease,
                },
            );
            messages.push(Stored {
                seq,
                failures: row.failures,
                parcel: row.parcel.clone(),
            });
        }
        Ok((!messages.is_empty()).then_some(Batch { claim, messages }))
    }

    async fn settle(&self, claim: Uuid, outcomes: &[(i64, Outcome)]) -> Result<(), MemoryError> {
        let mut data = self.data();
        let data = &mut *data;
        let now = Instant::now();
        for (seq, outcome) in outcomes {
            let Some(row) = data.outbox.get_mut(seq) else {
                continue;
            };
            let owned = data
                .lanes
                .get(&row.lane())
                .is_some_and(|lane| lane.claim == claim);
            match outcome {
                Outcome::Sent => {
                    data.outbox.remove(seq);
                }
                Outcome::Failed { retry_in, .. } if owned => {
                    row.failures += 1;
                    row.due = now + *retry_in;
                }
                Outcome::Dead { error } if owned => {
                    if let Some(row) = data.outbox.remove(seq) {
                        data.dead.push((row.parcel, error.clone()));
                    }
                }
                Outcome::Failed { .. } | Outcome::Dead { .. } => {}
            }
        }
        data.lanes.retain(|_, lane| lane.claim != claim);
        // Another relay may have found the lanes occupied.
        self.shared.new_message.notify_one();
        Ok(())
    }

    fn waiter(&self) -> MemoryWaiter {
        MemoryWaiter(self.shared.clone())
    }

    async fn first_time(
        &self,
        connection: &mut MemoryConnection,
        endpoint: &str,
        message: Uuid,
    ) -> Result<bool, MemoryError> {
        let noted = (endpoint.to_owned(), message);
        loop {
            let freed = self.shared.inbox_freed.notified();
            tokio::pin!(freed);
            // From here on it hears about every transaction that ends.
            freed.as_mut().enable();
            {
                let mut data = self.data();
                if data.inbox.contains_key(&noted) || connection.inbox.contains(&noted) {
                    return Ok(false);
                }
                if data.inbox_open.insert(noted.clone()) {
                    connection.inbox.push(noted);
                    return Ok(true);
                }
            }
            freed.await;
        }
    }

    async fn forget(&self, endpoint: &str, age: Duration) -> Result<u64, MemoryError> {
        let mut data = self.data();
        let before = data.inbox.len();
        data.inbox
            .retain(|(name, _), at| name != endpoint || at.elapsed() < age);
        Ok((before - data.inbox.len()) as u64)
    }
}
