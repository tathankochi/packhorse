//! What a relay does in one situation at a time. `simulation.rs` mixes all of them.

use std::time::Duration;

use packhorse_core::{
    Backoff, Message, Outbox, Outgoing, QueueSpec, Relay, Storage,
    testing::{MemoryBroker, MemoryStorage},
};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};

#[derive(Serialize, Deserialize)]
struct Note(u32);

impl Message for Note {
    const NAME: &'static str = "Test:Note";
}

/// A storage and a broker with the queue `q`, which gets all notes.
async fn setup() -> (MemoryStorage, MemoryBroker) {
    use packhorse_core::Broker;
    let broker = MemoryBroker::new();
    let mut queue = QueueSpec::new("q");
    queue.topics = vec![Note::NAME.into()];
    drop(broker.subscribe(&queue).await.unwrap());
    (MemoryStorage::new(), broker)
}

async fn store(storage: &MemoryStorage, messages: Vec<Outgoing>) {
    let outbox = Outbox::new(storage.clone());
    let mut tx = storage.begin().await.unwrap();
    for message in messages {
        outbox.add(&mut tx, message).await.unwrap();
    }
    MemoryStorage::commit(tx).await.unwrap();
}

fn note(number: u32) -> Outgoing {
    Outgoing::publish(&Note(number)).unwrap()
}

fn numbers(broker: &MemoryBroker) -> Vec<u32> {
    let number = |body: &[u8]| {
        packhorse_core::Incoming::from_slice(body)
            .unwrap()
            .decode::<Note>()
            .unwrap()
            .0
    };
    broker
        .messages("q")
        .iter()
        .map(|parcel| number(&parcel.body))
        .collect()
}

#[tokio::test(start_paused = true)]
async fn several_relays_send_each_message_once() {
    let (storage, broker) = setup().await;
    let relays: Vec<_> = (0..4)
        .map(|_| Relay::new(storage.clone(), broker.clone()).batch(7).spawn())
        .collect();
    for number in 0..500 {
        let message = note(number);
        let message = if number % 2 == 0 {
            message.key((number % 10).to_string())
        } else {
            message
        };
        store(&storage, vec![message]).await;
    }
    sleep(Duration::from_secs(60)).await;
    for relay in relays {
        relay.stop().await;
    }
    let mut numbers = numbers(&broker);
    numbers.sort();
    assert_eq!(numbers, (0..500).collect::<Vec<_>>());
    assert!(storage.outbox().is_empty());
}

#[tokio::test(start_paused = true)]
async fn sends_without_waiting_for_the_next_poll() {
    let (storage, broker) = setup().await;
    let relay = Relay::new(storage.clone(), broker.clone())
        .poll(Duration::from_secs(3600))
        .spawn();
    sleep(Duration::from_secs(5)).await;
    store(&storage, vec![note(1)]).await;
    sleep(Duration::from_millis(1)).await;
    assert_eq!(numbers(&broker), [1]);
    relay.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_outage_is_not_the_fault_of_the_messages() {
    let (storage, broker) = setup().await;
    let relay = Relay::new(storage.clone(), broker.clone())
        .attempts(
            1,
            Backoff::new(Duration::from_secs(1), Duration::from_secs(1)),
        )
        .spawn();
    broker.stop();
    store(&storage, (0..100).map(note).collect()).await;
    sleep(Duration::from_secs(24 * 3600)).await;
    assert_eq!(storage.outbox().len(), 100);

    broker.start();
    sleep(Duration::from_secs(20)).await;
    assert_eq!(numbers(&broker).len(), 100);
    assert!(storage.dead().is_empty());
    relay.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_refused_message_is_tried_again_and_then_put_aside() {
    let (storage, broker) = setup().await;
    let backoff = Backoff::new(Duration::from_secs(10), Duration::from_secs(1000));
    let relay = Relay::new(storage.clone(), broker.clone())
        .attempts(4, backoff)
        .spawn();
    let lost = Outgoing::send("nowhere", &Note(1)).unwrap().key("a");
    store(
        &storage,
        vec![lost, note(2).key("a"), note(3).key("b"), note(4)],
    )
    .await;

    // It fails at 0 s, and then after pauses of 5 to 10, 10 to 20 and 20 to 40 s.
    sleep(Duration::from_secs(34)).await;
    let mut others = numbers(&broker);
    others.sort();
    assert_eq!(others, [3, 4], "only messages with the same key wait");
    assert!(storage.dead().is_empty());

    sleep(Duration::from_secs(40)).await;
    let dead = storage.dead();
    assert_eq!(dead.len(), 1);
    assert_eq!(dead[0].0.destination.to_string(), "queue:nowhere");
    assert_eq!(dead[0].1, "there is no queue nowhere");
    assert!(numbers(&broker).contains(&2), "the next message goes on");
    assert!(storage.outbox().is_empty());
    relay.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_refusal_that_ends_costs_nothing() {
    let (storage, broker) = setup().await;
    broker.refuse("topic:Test:Note");
    let relay = Relay::new(storage.clone(), broker.clone()).spawn();
    store(&storage, vec![note(1).key("a"), note(2).key("a")]).await;
    sleep(Duration::from_secs(3)).await;
    assert_eq!(numbers(&broker), [0; 0]);
    broker.accept("topic:Test:Note");
    sleep(Duration::from_secs(10)).await;
    assert_eq!(numbers(&broker), [1, 2]);
    relay.stop().await;
}

#[tokio::test(start_paused = true)]
async fn stops_at_once_when_there_is_nothing_to_do() {
    let (storage, broker) = setup().await;
    let relay = Relay::new(storage.clone(), broker.clone())
        .poll(Duration::from_secs(3600))
        .spawn();
    sleep(Duration::from_secs(1)).await;
    let start = Instant::now();
    relay.stop().await;
    assert!(start.elapsed() < Duration::from_millis(10));

    // Also while the broker is away.
    broker.stop();
    let relay = Relay::new(storage, broker).spawn();
    sleep(Duration::from_secs(1)).await;
    let start = Instant::now();
    relay.stop().await;
    assert!(start.elapsed() < Duration::from_millis(10));
}
