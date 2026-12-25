use std::{
    collections::{HashMap, VecDeque},
    panic::AssertUnwindSafe,
    pin::Pin,
    sync::Arc,
    time::Duration,
};

use futures_util::FutureExt;
use tokio::{
    task::{JoinError, JoinSet},
    time::{Instant, sleep, timeout},
};
use tokio_util::{sync::CancellationToken, task::AbortOnDropHandle};
use tracing::{debug, error, info, warn};

use crate::{
    backoff::Backoff,
    broker::{Aside, Broker, Delivery, QueueSpec, Subscription},
    envelope::Incoming,
    handler::{Context, Handler, HandlerError, HandlerResult},
    message::{Message, check_name},
    running::Running,
    storage::Storage,
};

type Handle<S> = Arc<
    dyn for<'a> Fn(
            &'a Incoming,
            &'a mut Context<S>,
        ) -> Pin<Box<dyn Future<Output = HandlerResult> + Send + 'a>>
        + Send
        + Sync,
>;

/// Receives messages and gives them to handlers.
///
/// An endpoint has a name, which is also the name of its queue. Start it in several processes to
/// share the work: each message goes to one of them.
///
/// Messages with the same key are never handled at the same time in one process.
pub struct Endpoint<S: Storage, B> {
    storage: S,
    broker: B,
    handlers: HashMap<&'static str, Handle<S>>,
    settings: Settings,
}

#[derive(Debug, Clone)]
struct Settings {
    name: String,
    concurrency: u16,
    in_order: bool,
    attempts: u32,
    backoff: Backoff,
    timeout: Duration,
    remember: Duration,
}

impl<S: Storage, B: Broker> Endpoint<S, B> {
    /// An endpoint with the default settings and without handlers.
    pub fn new(name: impl Into<String>, storage: S, broker: B) -> Self {
        Self {
            storage,
            broker,
            handlers: HashMap::new(),
            settings: Settings {
                name: name.into(),
                concurrency: 16,
                in_order: false,
                attempts: 5,
                backoff: Backoff::new(Duration::from_millis(200), Duration::from_secs(30)),
                timeout: Duration::from_secs(300),
                remember: Duration::from_secs(7 * 24 * 3600),
            },
        }
    }

    /// Handles a type of message.
    ///
    /// # Panics
    ///
    /// If the endpoint already has a handler for it. Two different things to do for the same
    /// message are two endpoints, so that one can fail without repeating the other.
    pub fn on<M: Message, H: Handler<M, S>>(mut self, handler: H) -> Self {
        check_name::<M>();
        let handler = Arc::new(handler);
        let handle: Handle<S> = Arc::new(move |incoming, context| {
            let handler = handler.clone();
            Box::pin(async move {
                let message = incoming.decode::<M>().map_err(HandlerError::permanent)?;
                handler.handle(message, context).await
            })
        });
        let before = self.handlers.insert(M::NAME, handle);
        assert!(
            before.is_none(),
            "the endpoint has two handlers for {}",
            M::NAME
        );
        self
    }

    /// How many messages to handle at the same time. The default is 16. Each one uses a database
    /// connection, so the pool should have more than that.
    pub fn concurrency(mut self, messages: u16) -> Self {
        self.settings.concurrency = messages.max(1);
        self
    }

    /// Handles messages with the same key in the order in which they were stored, also when the
    /// endpoint runs in several processes. Only one of them gets messages then, the others stand
    /// by. Messages with different keys are still handled at the same time.
    ///
    /// A message that is put aside after too many failures does not hold up the ones behind it.
    pub fn in_order(mut self) -> Self {
        self.settings.in_order = true;
        self
    }

    /// How often to try a message, and how long to wait in between, before it is put aside in
    /// the queue `NAME_error`. The default is 5 times with 0.2 to 30 seconds in between.
    ///
    /// Time during which the database cannot be reached does not count.
    pub fn attempts(mut self, attempts: u32, backoff: Backoff) -> Self {
        self.settings.attempts = attempts.max(1);
        self.settings.backoff = backoff;
        self
    }

    /// How long a handler may take for one attempt. The default is 5 minutes.
    pub fn timeout(mut self, time: Duration) -> Self {
        self.settings.timeout = time;
        self
    }

    /// For how long to remember which messages were handled. A copy that arrives later is
    /// handled again. The default is 7 days.
    pub fn remember(mut self, time: Duration) -> Self {
        self.settings.remember = time;
        self
    }

    /// Starts the endpoint in the background.
    pub fn spawn(self) -> Running {
        let stop = CancellationToken::new();
        let task = tokio::spawn(self.run(stop.clone()));
        Running { stop, task }
    }

    /// Runs until `stop` is cancelled and the work in progress is done.
    pub async fn run(self, stop: CancellationToken) {
        let mut queue = QueueSpec::new(&self.settings.name);
        queue.topics = self.handlers.keys().map(|name| name.to_string()).collect();
        queue.topics.sort();
        queue.single_active = self.settings.in_order;
        // Room for messages that wait for an earlier one with the same key.
        queue.prefetch = self.settings.concurrency.saturating_mul(2);

        let worker = Arc::new(Worker {
            storage: self.storage,
            handlers: self.handlers,
            settings: self.settings,
            stop: stop.clone(),
        });
        let _forget = AbortOnDropHandle::new(tokio::spawn(worker.clone().forget_old_messages()));
        let mut work = Work {
            worker: worker.clone(),
            running: JoinSet::new(),
            rows: HashMap::new(),
            subscription: 0,
        };
        let pause = Backoff::new(Duration::from_millis(100), Duration::from_secs(15));
        let mut troubles = 0;
        while !stop.is_cancelled() {
            if troubles > 0 {
                stop.run_until_cancelled(sleep(pause.delay(troubles))).await;
            }
            if stop
                .run_until_cancelled(self.broker.ready())
                .await
                .is_none()
            {
                break;
            }
            let Some(subscription) = stop
                .run_until_cancelled(self.broker.subscribe(&queue))
                .await
            else {
                break;
            };
            match subscription {
                Ok(subscription) => {
                    info!(endpoint = queue.name, "receiving messages");
                    let received = work.receive(subscription, &stop).await;
                    troubles = if received { 1 } else { troubles + 1 };
                }
                Err(error) => {
                    troubles += 1;
                    warn!(endpoint = queue.name, %error, "cannot receive messages, will try again");
                }
            }
        }
    }
}

/// How the work on a message ended.
#[derive(Debug, PartialEq, Eq)]
enum Ending {
    /// The broker does not have the message any more.
    Finished,
    /// The broker still has the message, and delivers it again when the connection ends.
    Unfinished,
}

/// The messages that an endpoint has taken from its queue.
struct Work<S: Storage, D> {
    worker: Arc<Worker<S>>,
    running: JoinSet<Done>,
    /// Messages that wait for an earlier one with the same key. A key is here for as long as one
    /// of its messages is being handled.
    rows: HashMap<String, VecDeque<D>>,
    /// The number of the current subscription.
    subscription: u64,
}

struct Done {
    key: Option<String>,
    subscription: u64,
    ending: Ending,
}

impl<S: Storage, D: Delivery> Work<S, D> {
    /// Handles messages until the connection is lost or the endpoint has to stop. Returns whether
    /// there were any.
    async fn receive(
        &mut self,
        mut subscription: impl Subscription<Delivery = D>,
        stop: &CancellationToken,
    ) -> bool {
        self.subscription += 1;
        let received = self.receive_from(&mut subscription, stop).await;
        // All messages that aren't finished come again on the next subscription, in order. The
        // work on those that were started goes on, and the inbox recognises their copies.
        self.rows.values_mut().for_each(VecDeque::clear);
        subscription.close().await;
        received
    }

    async fn receive_from(
        &mut self,
        subscription: &mut impl Subscription<Delivery = D>,
        stop: &CancellationToken,
    ) -> bool {
        let concurrency = self.worker.settings.concurrency.into();
        let mut received = false;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => {
                    self.rows.values_mut().for_each(VecDeque::clear);
                    while let Some(done) = self.running.join_next().await {
                        self.done(done);
                    }
                    return received;
                }
                Some(done) = self.running.join_next() => {
                    if self.done(done) == Ending::Unfinished {
                        // The messages behind it must not overtake it.
                        return received;
                    }
                }
                delivery = subscription.next(), if self.running.len() < concurrency => {
                    let Some(delivery) = delivery else {
                        warn!(endpoint = self.worker.settings.name, "lost the connection to the broker");
                        return received;
                    };
                    received = true;
                    self.start(delivery);
                }
            }
        }
    }

    fn start(&mut self, delivery: D) {
        let key = delivery.key().map(str::to_owned);
        if let Some(key) = &key {
            if let Some(row) = self.rows.get_mut(key) {
                row.push_back(delivery);
                return;
            }
            self.rows.insert(key.clone(), VecDeque::new());
        }
        self.run(key, delivery);
    }

    fn run(&mut self, key: Option<String>, delivery: D) {
        let (worker, subscription) = (self.worker.clone(), self.subscription);
        self.running.spawn(async move {
            Done {
                key,
                subscription,
                ending: worker.work_on(delivery).await,
            }
        });
    }

    /// Goes on with the next message that has the same key. Returns whether the current
    /// subscription has to end because of a message that was not finished.
    fn done(&mut self, result: Result<Done, JoinError>) -> Ending {
        // Panics of handlers are caught before this, so an error here is a bug in this library.
        let done = result.expect("the work on a message does not panic");
        // A message of an earlier subscription has come again on this one, where it is first in
        // its row.
        let ending = if done.subscription == self.subscription {
            done.ending
        } else {
            Ending::Finished
        };
        if let Some(key) = done.key
            && let Some(row) = self.rows.get_mut(&key)
        {
            match row.pop_front() {
                Some(next) if ending == Ending::Finished => self.run(Some(key), next),
                _ => {
                    self.rows.remove(&key);
                }
            }
        }
        ending
    }
}

struct Worker<S: Storage> {
    storage: S,
    handlers: HashMap<&'static str, Handle<S>>,
    settings: Settings,
    stop: CancellationToken,
}

enum Attempt<E> {
    Done,
    Copy,
    /// The handler failed.
    Failed(HandlerError),
    /// The database failed, which says nothing about the message.
    Storage(E),
}

impl<S: Storage> Worker<S> {
    async fn work_on(&self, delivery: impl Delivery) -> Ending {
        let endpoint = &self.settings.name;
        let aside = match Incoming::from_slice(delivery.body()) {
            Err(error) => {
                error!(endpoint, %error, "cannot read a message, it is put aside");
                Some(Aside::Failed {
                    error: error.to_string(),
                })
            }
            Ok(incoming) if incoming.is_expired() => {
                debug!(endpoint, id = %incoming.id(), "ignored an expired message");
                None
            }
            Ok(incoming) => {
                match incoming
                    .names()
                    .iter()
                    .find_map(|name| self.handlers.get(name.as_str()))
                {
                    None => {
                        warn!(endpoint, id = %incoming.id(), names = ?incoming.names(), "no handler for a message, it is put aside");
                        Some(Aside::Skipped)
                    }
                    Some(handle) => match self.handle(&incoming, handle).await {
                        // The endpoint has to stop.
                        None => return Ending::Unfinished,
                        Some(result) => result.err().map(|error| Aside::Failed { error }),
                    },
                }
            }
        };
        let finished = match aside {
            None => delivery.finish().await,
            Some(why) => delivery.put_aside(&why).await,
        };
        match finished {
            Ok(()) => Ending::Finished,
            Err(error) => {
                debug!(endpoint, %error, "cannot finish a message, the broker will deliver it again");
                Ending::Unfinished
            }
        }
    }

    /// Tries until the message is handled or has failed for good. Returns `None` if the endpoint
    /// has to stop before that.
    async fn handle(&self, incoming: &Incoming, handle: &Handle<S>) -> Option<Result<(), String>> {
        let endpoint = &self.settings.name;
        let id = incoming.id();
        let mut failures = 0;
        let mut storage_failures = 0;
        loop {
            let pause = match self.attempt(incoming, handle, failures + 1).await {
                Attempt::Done => return Some(Ok(())),
                Attempt::Copy => {
                    debug!(endpoint, %id, "dropped a copy of a message");
                    return Some(Ok(()));
                }
                Attempt::Failed(error) => {
                    // A handler also fails when the database goes away under it. Then the
                    // message is not to blame, and this attempt doesn't count.
                    if let Err(lost) = self.storage.begin().await {
                        storage_failures += 1;
                        warn!(endpoint, %id, %error, database = %lost, "a handler failed while the database is unavailable, will try again");
                        self.settings.backoff.delay(storage_failures)
                    } else {
                        storage_failures = 0;
                        failures += 1;
                        if error.is_permanent() || failures >= self.settings.attempts {
                            error!(endpoint, %id, %error, failures, "a message failed for good, it is put aside");
                            return Some(Err(error.to_string()));
                        }
                        let pause = self.settings.backoff.delay(failures);
                        warn!(endpoint, %id, %error, failures, retry_in = ?pause, "a handler failed");
                        pause
                    }
                }
                Attempt::Storage(error) => {
                    storage_failures += 1;
                    let pause = self.settings.backoff.delay(storage_failures);
                    warn!(endpoint, %id, %error, retry_in = ?pause, "the database failed");
                    pause
                }
            };
            self.stop.run_until_cancelled(sleep(pause)).await?;
        }
    }

    async fn attempt(
        &self,
        incoming: &Incoming,
        handle: &Handle<S>,
        attempt: u32,
    ) -> Attempt<S::Error> {
        let mut transaction = match self.storage.begin().await {
            Ok(transaction) => transaction,
            Err(error) => return Attempt::Storage(error),
        };
        let endpoint = &self.settings.name;
        match self
            .storage
            .first_time(&mut transaction, endpoint, incoming.id())
            .await
        {
            Ok(true) => {}
            Ok(false) => return Attempt::Copy,
            Err(error) => return Attempt::Storage(error),
        }
        let mut context = Context::new(
            self.storage.clone(),
            transaction,
            incoming.clone(),
            endpoint.clone(),
            attempt,
        );
        let result = {
            let work = AssertUnwindSafe(handle(incoming, &mut context)).catch_unwind();
            match timeout(self.settings.timeout, work).await {
                Ok(Ok(result)) => result,
                Ok(Err(panic)) => Err(HandlerError::retry(panic_text(&*panic))),
                Err(_) => Err(HandlerError::retry(format!(
                    "the handler took longer than {:?}",
                    self.settings.timeout
                ))),
            }
        };
        match result {
            // An error here can also mean that the commit worked but the answer got lost. The
            // next attempt finds out, because the message is in the inbox then.
            Ok(()) => match S::commit(context.transaction).await {
                Ok(()) => Attempt::Done,
                Err(error) => Attempt::Storage(error),
            },
            Err(error) => Attempt::Failed(error),
        }
    }

    async fn forget_old_messages(self: Arc<Self>) {
        let remember = self.settings.remember;
        let every = (remember / 100).clamp(Duration::from_secs(1), Duration::from_secs(3600));
        // Not at once, and not in all processes at the same time.
        let mut next = Instant::now() + every.mul_f64(fastrand::f64());
        loop {
            tokio::time::sleep_until(next).await;
            next = Instant::now() + every;
            match self.storage.forget(&self.settings.name, remember).await {
                Ok(count) => {
                    debug!(endpoint = self.settings.name, count, "forgot old messages")
                }
                Err(error) => {
                    warn!(endpoint = self.settings.name, %error, "cannot forget old messages")
                }
            }
        }
    }
}

fn panic_text(panic: &(dyn std::any::Any + Send)) -> String {
    let text = panic
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| panic.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("no message");
    format!("the handler panicked: {text}")
}
