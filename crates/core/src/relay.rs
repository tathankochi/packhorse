use std::{
    collections::HashMap,
    sync::atomic::{AtomicBool, Ordering},
    time::Duration,
};

use futures_util::{StreamExt, stream};
use tokio::time::{Instant, sleep, timeout};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};
use uuid::Uuid;

use crate::{
    backoff::Backoff,
    broker::{Broker, SendError},
    running::Running,
    storage::{Batch, Outcome, Storage, Stored, Waiter},
};

/// Sends the messages from the outbox to the broker.
///
/// Run at least one. More of them, in the same or in other processes, share the work.
///
/// A message leaves the outbox after the broker confirmed that it has it. If the program dies in
/// between, the message is sent again with the same id, and the receiving
/// [`Endpoint`](crate::Endpoint) drops the copy.
#[derive(Debug, Clone)]
pub struct Relay<S, B> {
    storage: S,
    broker: B,
    batch: u32,
    concurrency: usize,
    lease: Duration,
    send_timeout: Duration,
    poll: Duration,
    attempts: u32,
    backoff: Backoff,
}

impl<S: Storage, B: Broker> Relay<S, B> {
    /// A relay with the default settings.
    pub fn new(storage: S, broker: B) -> Self {
        Self {
            storage,
            broker,
            batch: 256,
            concurrency: 64,
            lease: Duration::from_secs(30),
            send_timeout: Duration::from_secs(10),
            poll: Duration::from_secs(1),
            attempts: 10,
            backoff: Backoff::new(Duration::from_secs(1), Duration::from_secs(300)),
        }
    }

    /// How many messages to take at a time. The default is 256.
    pub fn batch(mut self, messages: u32) -> Self {
        self.batch = messages.max(1);
        self
    }

    /// How many messages to send at the same time. Messages with the same key are always sent
    /// one after the other. The default is 64.
    pub fn concurrency(mut self, messages: usize) -> Self {
        self.concurrency = messages.max(1);
        self
    }

    /// How long to wait for the broker to confirm a message. The default is 10 seconds.
    pub fn send_timeout(mut self, time: Duration) -> Self {
        self.send_timeout = time;
        self
    }

    /// For how long a batch is reserved. When a relay dies, its messages wait this long before
    /// another one sends them. At least twice the time of [`send_timeout`](Self::send_timeout)
    /// is used. The default is 30 seconds.
    pub fn lease(mut self, time: Duration) -> Self {
        self.lease = time;
        self
    }

    /// How often to look for messages when the database gave no sign of new ones. The default is
    /// 1 second.
    pub fn poll(mut self, time: Duration) -> Self {
        self.poll = time;
        self
    }

    /// How often to offer a message to a broker that refuses it, and how long to wait in
    /// between, before the message is put aside. The default is 10 times with 1 second to 5
    /// minutes in between.
    ///
    /// Time during which the broker cannot be reached does not count.
    pub fn attempts(mut self, attempts: u32, backoff: Backoff) -> Self {
        self.attempts = attempts.max(1);
        self.backoff = backoff;
        self
    }

    /// Starts the relay in the background.
    pub fn spawn(self) -> Running {
        let stop = CancellationToken::new();
        let task = tokio::spawn(self.run(stop.clone()));
        Running { stop, task }
    }

    /// Runs until `stop` is cancelled and the work in progress is done.
    pub async fn run(self, stop: CancellationToken) {
        let lease = self.lease.max(self.send_timeout * 2);
        let pause = Backoff::new(Duration::from_millis(100), Duration::from_secs(15));
        let mut waiter = self.storage.waiter();
        let mut troubles = 0;
        while !stop.is_cancelled() {
            if troubles > 0
                && stop
                    .run_until_cancelled(sleep(pause.delay(troubles)))
                    .await
                    .is_none()
            {
                break;
            }
            // Take nothing while the broker is away, so that lanes aren't reserved in vain.
            if stop
                .run_until_cancelled(self.broker.ready())
                .await
                .is_none()
            {
                break;
            }
            // Measured before the claim, so that it ends here before it ends in the database.
            let deadline = Instant::now() + lease;
            let batch = match self.storage.claim(self.batch, lease).await {
                Ok(Some(batch)) => batch,
                Ok(None) => {
                    troubles = 0;
                    stop.run_until_cancelled(waiter.wait(self.poll)).await;
                    continue;
                }
                Err(error) => {
                    troubles += 1;
                    warn!(%error, "cannot read the outbox, will try again");
                    continue;
                }
            };
            let Batch { claim, messages } = batch;
            debug!(messages = messages.len(), %claim, "claimed a batch");
            let (outcomes, broker_works) = self.deliver(messages, deadline).await;
            troubles = if broker_works { 0 } else { troubles + 1 };
            self.settle(claim, &outcomes, deadline).await;
        }
    }

    /// Returns what happened, and whether the broker can be used.
    async fn deliver(
        &self,
        messages: Vec<Stored>,
        deadline: Instant,
    ) -> (Vec<(i64, Outcome)>, bool) {
        // Messages with the same key form a row, any other message is a row of its own.
        let mut rows: Vec<Vec<Stored>> = Vec::with_capacity(messages.len());
        let mut row_of_key: HashMap<String, usize> = HashMap::new();
        for message in messages {
            match &message.parcel.key {
                None => rows.push(vec![message]),
                Some(key) => match row_of_key.get(key) {
                    Some(&row) => rows[row].push(message),
                    None => {
                        row_of_key.insert(key.clone(), rows.len());
                        rows.push(vec![message]);
                    }
                },
            }
        }
        let broker_works = AtomicBool::new(true);
        let outcomes = stream::iter(rows)
            .map(|row| self.deliver_in_order(row, deadline, &broker_works))
            .buffer_unordered(self.concurrency)
            .concat()
            .await;
        (outcomes, broker_works.into_inner())
    }

    /// Sends messages one after the other. Stops when one has to wait, because the ones behind it
    /// must not overtake it.
    async fn deliver_in_order(
        &self,
        messages: Vec<Stored>,
        deadline: Instant,
        broker_works: &AtomicBool,
    ) -> Vec<(i64, Outcome)> {
        let mut outcomes = Vec::with_capacity(messages.len());
        for message in messages {
            let id = message.parcel.id;
            // What isn't started in time belongs to the next one who claims it.
            if !broker_works.load(Ordering::Relaxed)
                || Instant::now() + self.send_timeout > deadline
            {
                break;
            }
            match timeout(self.send_timeout, self.broker.send(&message.parcel)).await {
                Ok(Ok(())) => outcomes.push((message.seq, Outcome::Sent)),
                Ok(Err(SendError::Refused(reason))) => {
                    let failures = message.failures.saturating_add(1);
                    let error = reason.to_string();
                    if failures >= self.attempts {
                        error!(%id, %error, failures, "the broker refused a message too often, it is put aside");
                        outcomes.push((message.seq, Outcome::Dead { error }));
                    } else {
                        let retry_in = self.backoff.delay(failures);
                        warn!(%id, %error, failures, ?retry_in, "the broker refused a message");
                        outcomes.push((message.seq, Outcome::Failed { retry_in, error }));
                        break;
                    }
                }
                Ok(Err(SendError::Unavailable(error))) => {
                    if broker_works.swap(false, Ordering::Relaxed) {
                        warn!(%error, "the broker is unavailable, messages wait in the outbox");
                    }
                    break;
                }
                Err(_) => {
                    if broker_works.swap(false, Ordering::Relaxed) {
                        warn!(timeout = ?self.send_timeout, "the broker does not confirm messages, they wait in the outbox");
                    }
                    break;
                }
            }
        }
        outcomes
    }

    /// Tries for as long as the lanes are ours. After that, someone else sends the messages again.
    async fn settle(&self, claim: Uuid, outcomes: &[(i64, Outcome)], deadline: Instant) {
        let pause = Backoff::new(Duration::from_millis(50), Duration::from_secs(1));
        let mut failures = 0;
        loop {
            match self.storage.settle(claim, outcomes).await {
                Ok(()) => return debug!(messages = outcomes.len(), %claim, "settled a batch"),
                Err(error) => {
                    failures += 1;
                    let pause = pause.delay(failures);
                    if Instant::now() + pause >= deadline {
                        return error!(%error, "cannot note which messages were sent, they will be sent again");
                    }
                    warn!(%error, "cannot note which messages were sent, will try again");
                    sleep(pause).await;
                }
            }
        }
    }
}
