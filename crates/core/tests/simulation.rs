//! Runs a small system of services in simulated time while everything around it fails: programs
//! die at any moment, answers get lost, calls hang, the broker goes away, handlers fail and
//! panic. Afterwards every message must have had its effect exactly once and in order.
//!
//! Each seed is another run. To try more of them, or a single one again:
//!
//! ```text
//! PACKHORSE_SEEDS=0..20000 cargo test --release -p packhorse-core --test simulation
//! PACKHORSE_SEEDS=1234..1235 cargo test -p packhorse-core --test simulation
//! ```

use std::{
    collections::{BTreeMap, BTreeSet},
    ops::{Deref, DerefMut, Range},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use packhorse_core::{
    Aside, Backoff, Batch, BoxError, Broker, Context, Delivery, Endpoint, Handler, HandlerError,
    HandlerResult, Incoming, Message, Outbox, Outcome, Outgoing, Parcel, QueueSpec, Relay,
    SendError, Storage, Subscription,
    testing::{
        MemoryBroker, MemoryConnection, MemoryDelivery, MemoryStorage, MemorySubscription,
        MemoryTransaction, MemoryWaiter,
    },
};
use serde::{Deserialize, Serialize};
use tokio::{
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Decides when something goes wrong.
#[derive(Clone)]
struct Faults(Arc<AtomicBool>);

#[derive(Debug, thiserror::Error)]
#[error("simulated failure")]
struct Fault;

impl Faults {
    fn happens(&self, one_in: u32) -> bool {
        self.0.load(Ordering::Relaxed) && fastrand::u32(0..one_in) == 0
    }

    /// Takes some time, sometimes a lot, and sometimes fails.
    async fn strike(&self) -> Result<(), Fault> {
        let time = match () {
            () if self.happens(150) => fastrand::u64(5_000..60_000),
            () if self.happens(10) => fastrand::u64(20..2_000),
            () => fastrand::u64(0..5),
        };
        sleep(Duration::from_millis(time)).await;
        if self.happens(40) { Err(Fault) } else { Ok(()) }
    }
}

/// A storage or a broker with faults. A call can fail before it did anything and also after it
/// worked, when only the answer gets lost.
#[derive(Clone)]
struct Faulty<T> {
    inner: T,
    faults: Faults,
}

struct FaultyTransaction {
    inner: MemoryTransaction,
    faults: Faults,
}

impl Deref for FaultyTransaction {
    type Target = MemoryConnection;
    fn deref(&self) -> &MemoryConnection {
        &self.inner
    }
}

impl DerefMut for FaultyTransaction {
    fn deref_mut(&mut self) -> &mut MemoryConnection {
        &mut self.inner
    }
}

fn never_fails<T>(result: Result<T, std::convert::Infallible>) -> T {
    match result {
        Ok(value) => value,
    }
}

impl Storage for Faulty<MemoryStorage> {
    type Connection = MemoryConnection;
    type Transaction = FaultyTransaction;
    type Waiter = MemoryWaiter;
    type Error = Fault;

    async fn begin(&self) -> Result<FaultyTransaction, Fault> {
        self.faults.strike().await?;
        let inner = never_fails(self.inner.begin().await);
        Ok(FaultyTransaction {
            inner,
            faults: self.faults.clone(),
        })
    }

    async fn commit(tx: FaultyTransaction) -> Result<(), Fault> {
        tx.faults.strike().await?;
        never_fails(MemoryStorage::commit(tx.inner).await);
        tx.faults.strike().await
    }

    async fn add(&self, connection: &mut MemoryConnection, parcel: &Parcel) -> Result<(), Fault> {
        self.faults.strike().await?;
        never_fails(self.inner.add(connection, parcel).await);
        Ok(())
    }

    async fn claim(&self, limit: u32, lease: Duration) -> Result<Option<Batch>, Fault> {
        self.faults.strike().await?;
        let batch = never_fails(self.inner.claim(limit, lease).await);
        self.faults.strike().await?;
        Ok(batch)
    }

    async fn settle(&self, claim: Uuid, outcomes: &[(i64, Outcome)]) -> Result<(), Fault> {
        self.faults.strike().await?;
        never_fails(self.inner.settle(claim, outcomes).await);
        self.faults.strike().await
    }

    fn waiter(&self) -> MemoryWaiter {
        self.inner.waiter()
    }

    async fn first_time(
        &self,
        connection: &mut MemoryConnection,
        endpoint: &str,
        message: Uuid,
    ) -> Result<bool, Fault> {
        self.faults.strike().await?;
        Ok(never_fails(
            self.inner.first_time(connection, endpoint, message).await,
        ))
    }

    async fn forget(&self, endpoint: &str, age: Duration) -> Result<u64, Fault> {
        self.faults.strike().await?;
        Ok(never_fails(self.inner.forget(endpoint, age).await))
    }
}

impl Broker for Faulty<MemoryBroker> {
    type Subscription = Faulty<MemorySubscription>;

    async fn ready(&self) {
        self.inner.ready().await;
    }

    async fn send(&self, parcel: &Parcel) -> Result<(), SendError> {
        if self.faults.happens(60) {
            // Still on its way when the sender has given up long ago.
            let (broker, parcel) = (self.inner.clone(), parcel.clone());
            tokio::spawn(async move {
                sleep(Duration::from_millis(fastrand::u64(0..90_000))).await;
                let _ = broker.send(&parcel).await;
            });
            return Err(SendError::Unavailable(Fault.into()));
        }
        self.faults
            .strike()
            .await
            .map_err(|fault| SendError::Unavailable(fault.into()))?;
        if self.faults.happens(100) {
            return Err(SendError::Refused(Fault.into()));
        }
        self.inner.send(parcel).await?;
        self.faults
            .strike()
            .await
            .map_err(|fault| SendError::Unavailable(fault.into()))
    }

    async fn subscribe(&self, queue: &QueueSpec) -> Result<Self::Subscription, BoxError> {
        self.faults.strike().await?;
        let inner = self.inner.subscribe(queue).await?;
        Ok(Faulty {
            inner,
            faults: self.faults.clone(),
        })
    }
}

impl Subscription for Faulty<MemorySubscription> {
    type Delivery = Faulty<MemoryDelivery>;

    async fn next(&mut self) -> Option<Self::Delivery> {
        let inner = self.inner.next().await?;
        Some(Faulty {
            inner,
            faults: self.faults.clone(),
        })
    }

    async fn close(self) {
        // Takes some time, during which the messages in work may be finished.
        let _ = self.faults.strike().await;
        self.inner.close().await;
    }
}

impl Delivery for Faulty<MemoryDelivery> {
    fn body(&self) -> &[u8] {
        self.inner.body()
    }

    fn key(&self) -> Option<&str> {
        self.inner.key()
    }

    async fn finish(self) -> Result<(), BoxError> {
        self.faults.strike().await?;
        self.inner.finish().await
    }

    async fn put_aside(self, why: &Aside) -> Result<(), BoxError> {
        self.faults.strike().await?;
        self.inner.put_aside(why).await
    }
}

/// Something happened to an order. Messages about the same order have to stay in order.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
struct Step {
    order: String,
    number: u32,
}

impl Message for Step {
    const NAME: &'static str = "Sim:Step";
}

/// The answer to a step.
#[derive(Debug, Clone, Serialize, Deserialize)]
struct Billed(Step);

impl Message for Billed {
    const NAME: &'static str = "Sim:Billed";
}

impl Step {
    /// No handler can do anything with this one.
    fn is_poison(&self) -> bool {
        self.number % 10 == 7
    }
}

struct Billing(Faults);

impl Handler<Step, Faulty<MemoryStorage>> for Billing {
    async fn handle(
        &self,
        step: Step,
        context: &mut Context<Faulty<MemoryStorage>>,
    ) -> HandlerResult {
        context
            .db()
            .write(format!("billed {} {}", step.order, step.number));
        self.0.strike().await?;
        if step.is_poison() {
            return Err(HandlerError::permanent("poison"));
        }
        let key = step.order.clone();
        context
            .add(Outgoing::publish(&Billed(step))?.key(key))
            .await?;
        if self.0.happens(100) {
            panic!("simulated panic");
        }
        if self.0.happens(50) {
            return Err(HandlerError::retry("simulated error"));
        }
        Ok(())
    }
}

struct Audit;

impl Handler<Billed, Faulty<MemoryStorage>> for Audit {
    async fn handle(
        &self,
        Billed(step): Billed,
        context: &mut Context<Faulty<MemoryStorage>>,
    ) -> HandlerResult {
        context
            .db()
            .write(format!("audited {} {}", step.order, step.number));
        Ok(())
    }
}

/// A program that is stopped or killed now and then and started again, until `calm`.
async fn unreliable_program<F: Future<Output = ()> + Send + 'static>(
    faults: Faults,
    calm: CancellationToken,
    program: impl Fn(CancellationToken) -> F,
) {
    loop {
        let stop = CancellationToken::new();
        let mut run = tokio::spawn(program(stop.clone()));
        if !faults.happens(1) {
            run.await.expect("the program panicked");
            return;
        }
        let life = Duration::from_millis(fastrand::u64(10..120_000));
        calm.run_until_cancelled(sleep(life)).await;
        if faults.happens(3) {
            stop.cancel();
            // Every call in it ends at some time, so it has to end as well.
            if let Ok(end) = timeout(Duration::from_secs(3600), &mut run).await {
                end.expect("the program panicked");
            } else {
                panic!("a program does not stop");
            }
        } else {
            run.abort();
            let _ = run.await;
        }
        calm.run_until_cancelled(sleep(Duration::from_millis(fastrand::u64(0..20_000))))
            .await;
    }
}

async fn simulate(seed: u64) -> Vec<String> {
    fastrand::seed(seed);
    let faults = Faults(Arc::new(AtomicBool::new(true)));
    let database = MemoryStorage::new();
    let memory_broker = MemoryBroker::new();
    let storage = Faulty {
        inner: database.clone(),
        faults: faults.clone(),
    };
    let broker = Faulty {
        inner: memory_broker.clone(),
        faults: faults.clone(),
    };
    let calm = CancellationToken::new();
    let backoff = Backoff::new(Duration::from_millis(100), Duration::from_secs(5));

    let mut programs = JoinSet::new();
    for _ in 0..2 {
        let (storage, broker) = (storage.clone(), broker.clone());
        programs.spawn(unreliable_program(
            faults.clone(),
            calm.clone(),
            move |stop| {
                Relay::new(storage.clone(), broker.clone())
                    .batch(20)
                    .attempts(1000, backoff)
                    .run(stop)
            },
        ));
    }
    for _ in 0..2 {
        let (storage, broker, faults) = (storage.clone(), broker.clone(), faults.clone());
        programs.spawn(unreliable_program(
            faults.clone(),
            calm.clone(),
            move |stop| {
                Endpoint::new("billing", storage.clone(), broker.clone())
                    .on::<Step, _>(Billing(faults.clone()))
                    .in_order()
                    .concurrency(4)
                    .attempts(1000, backoff)
                    .run(stop)
            },
        ));
    }
    for _ in 0..2 {
        let (storage, broker) = (storage.clone(), broker.clone());
        programs.spawn(unreliable_program(
            broker.faults.clone(),
            calm.clone(),
            move |stop| {
                Endpoint::new("audit", storage.clone(), broker.clone())
                    .on::<Billed, _>(Audit)
                    .attempts(1000, backoff)
                    .run(stop)
            },
        ));
    }

    // Events before the first subscription would be lost by design, so wait for the queues.
    while !(memory_broker.has_queue("billing") && memory_broker.has_queue("audit")) {
        sleep(Duration::from_millis(10)).await;
    }

    // The broker goes away now and then.
    let outages = tokio::spawn({
        let broker = memory_broker.clone();
        async move {
            loop {
                sleep(Duration::from_millis(fastrand::u64(1_000..90_000))).await;
                if fastrand::bool() {
                    broker.disconnect();
                } else {
                    broker.stop();
                    sleep(Duration::from_millis(fastrand::u64(100..40_000))).await;
                    broker.start();
                }
            }
        }
    });

    // The application stores orders. What it cannot commit must not have any effect.
    let mut writers = JoinSet::new();
    for writer in 0..3 {
        let database = database.clone();
        writers.spawn(async move {
            let outbox = Outbox::new(database.clone());
            for number in 0..25 {
                sleep(Duration::from_millis(fastrand::u64(0..8_000))).await;
                let step = Step {
                    order: format!("order{writer}"),
                    number,
                };
                let mut tx = never_fails(database.begin().await);
                tx.write(format!("placed {} {number}", step.order));
                let message = Outgoing::publish(&step).unwrap().key(&step.order);
                outbox.add(&mut tx, message).await.unwrap();
                if fastrand::u8(0..10) > 0 {
                    never_fails(MemoryStorage::commit(tx).await);
                }
            }
        });
    }
    writers.join_all().await;

    // Everything works again. Now the rest has to arrive in a limited time.
    faults.0.store(false, Ordering::Relaxed);
    outages.abort();
    memory_broker.start();
    calm.cancel();
    let start = Instant::now();
    let count = |journal: &[String], what: &str| {
        journal.iter().filter(|line| line.starts_with(what)).count()
    };
    loop {
        let journal = database.journal();
        let placed = count(&journal, "placed");
        let poison = memory_broker.messages("billing_error").len();
        if count(&journal, "audited") + poison >= placed && database.outbox().is_empty() {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(600),
            "seed {seed}: messages are stuck: {placed} placed, {} billed, {} audited, {} in the outbox",
            count(&journal, "billed"),
            count(&journal, "audited"),
            database.outbox().len(),
        );
        sleep(Duration::from_millis(500)).await;
    }
    // Time for copies to do harm, if they can.
    sleep(Duration::from_secs(300)).await;
    programs.abort_all();

    while let Some(end) = programs.try_join_next() {
        end.expect("a program failed");
    }
    programs.abort_all();

    let journal = database.journal();
    let steps = |what: &str| -> Vec<Step> {
        let lines = journal
            .iter()
            .filter_map(|line| line.strip_prefix(what)?.strip_prefix(' '));
        let step = |line: &str| {
            let (order, number) = line.split_once(' ').unwrap();
            Step {
                order: order.into(),
                number: number.parse().unwrap(),
            }
        };
        lines.map(step).collect()
    };
    let by_order = |steps: &[Step]| {
        let mut orders: BTreeMap<String, Vec<u32>> = BTreeMap::new();
        for step in steps {
            orders
                .entry(step.order.clone())
                .or_default()
                .push(step.number);
        }
        orders
    };
    let (poison, good): (Vec<_>, Vec<_>) = steps("placed").into_iter().partition(Step::is_poison);
    assert_eq!(
        by_order(&steps("billed")),
        by_order(&good),
        "seed {seed}: not once and in order"
    );
    let mut audited = steps("audited");
    audited.sort();
    let mut good = good;
    good.sort();
    assert_eq!(
        audited, good,
        "seed {seed}: the messages of a handler had a different effect"
    );
    let aside: BTreeSet<Step> = memory_broker
        .messages("billing_error")
        .iter()
        .map(|parcel| {
            Incoming::from_slice(&parcel.body)
                .unwrap()
                .decode()
                .unwrap()
        })
        .collect();
    assert_eq!(
        aside,
        poison.into_iter().collect(),
        "seed {seed}: the wrong messages put aside"
    );
    assert!(
        database.dead().is_empty(),
        "seed {seed}: a message was given up"
    );
    for queue in [
        "billing",
        "audit",
        "audit_error",
        "billing_skipped",
        "audit_skipped",
    ] {
        assert!(
            memory_broker.messages(queue).is_empty(),
            "seed {seed}: messages left in {queue}"
        );
    }
    journal
}

fn seeds() -> Range<u64> {
    let Ok(range) = std::env::var("PACKHORSE_SEEDS") else {
        return 0..400;
    };
    let (from, to) = range.split_once("..").expect("PACKHORSE_SEEDS is FROM..TO");
    from.parse().unwrap()..to.parse().unwrap()
}

fn run(seed: u64) -> Vec<String> {
    tokio::runtime::Builder::new_current_thread()
        .enable_time()
        .start_paused(true)
        .build()
        .unwrap()
        .block_on(simulate(seed))
}

#[test]
fn every_message_has_its_effect_exactly_once_and_in_order() {
    // The panics of handlers are part of the plan.
    let hook = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        if info.payload().downcast_ref::<&str>() != Some(&"simulated panic") {
            hook(info);
        }
    }));
    let seeds = seeds();
    let next = std::sync::atomic::AtomicU64::new(seeds.start);
    std::thread::scope(|scope| {
        for _ in 0..std::thread::available_parallelism().map_or(4, |n| n.get().min(8)) {
            scope.spawn(|| {
                loop {
                    let seed = next.fetch_add(1, Ordering::Relaxed);
                    if seed >= seeds.end {
                        return;
                    }
                    run(seed);
                }
            });
        }
    });
}
