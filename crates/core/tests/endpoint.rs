//! What an endpoint does in one situation at a time. `simulation.rs` mixes all of them.

use std::{
    sync::{
        Arc,
        atomic::{AtomicU32, AtomicUsize, Ordering},
    },
    time::Duration,
};

use packhorse_core::{
    Backoff, Broker, Context, Destination, Endpoint, Handler, HandlerError, HandlerResult,
    Incoming, Message, Outgoing, Parcel, Relay,
    testing::{MemoryBroker, MemoryStorage},
};
use serde::{Deserialize, Serialize};
use tokio::time::{Instant, sleep};
use uuid::Uuid;

#[derive(Debug, Serialize, Deserialize)]
struct Note(u32);

impl Message for Note {
    const NAME: &'static str = "Test:Note";
}

#[derive(Debug, Serialize, Deserialize)]
struct Echo(u32);

impl Message for Echo {
    const NAME: &'static str = "Test:Echo";
}

type Endpoints = Endpoint<MemoryStorage, MemoryBroker>;

fn setup() -> (MemoryStorage, MemoryBroker, Endpoints) {
    let (storage, broker) = (MemoryStorage::new(), MemoryBroker::new());
    let endpoint = Endpoint::new("e", storage.clone(), broker.clone()).attempts(
        3,
        Backoff::new(Duration::from_secs(1), Duration::from_secs(1)),
    );
    (storage, broker, endpoint)
}

async fn send(broker: &MemoryBroker, message: Outgoing) -> Uuid {
    let id = message.message_id();
    broker.send(&message.into_parcel()).await.unwrap();
    id
}

fn note(number: u32) -> Outgoing {
    Outgoing::publish(&Note(number)).unwrap()
}

/// Writes down the number, and does what the test wants.
struct Recorder<F>(F);

impl<F, R> Handler<Note, MemoryStorage> for Recorder<F>
where
    F: Fn(u32, u32) -> R + Send + Sync + 'static,
    R: Future<Output = HandlerResult> + Send,
{
    async fn handle(&self, Note(n): Note, context: &mut Context<MemoryStorage>) -> HandlerResult {
        context.db().write(n.to_string());
        self.0(n, context.attempt()).await
    }
}

async fn soon() {
    sleep(Duration::from_millis(1)).await;
}

#[tokio::test(start_paused = true)]
async fn a_copy_is_dropped() {
    let (storage, broker, endpoint) = setup();
    let endpoint = endpoint
        .on::<Note, _>(Recorder(async |_, _| Ok(())))
        .spawn();
    soon().await;
    let id = send(&broker, note(1)).await;
    send(&broker, note(1).id(id)).await;
    send(&broker, note(2)).await;
    sleep(Duration::from_secs(1)).await;
    let mut journal = storage.journal();
    journal.sort();
    assert_eq!(journal, ["1", "2"]);
    assert!(broker.messages("e").is_empty());
    endpoint.stop().await;
}

#[tokio::test(start_paused = true)]
async fn a_failure_is_undone_and_tried_again() {
    let (storage, broker, endpoint) = setup();
    let handler = Recorder(async |n, attempt| match (n, attempt) {
        (_, 3) => Ok(()),
        (1, _) => Err(HandlerError::retry("not yet")),
        (2, _) => panic!("oh no"),
        (_, _) => std::future::pending().await,
    });
    let endpoint = endpoint
        .timeout(Duration::from_secs(5))
        .on::<Note, _>(handler)
        .spawn();
    soon().await;
    for number in 1..=3 {
        send(&broker, note(number)).await;
    }
    sleep(Duration::from_secs(20)).await;
    let mut journal = storage.journal();
    journal.sort();
    assert_eq!(journal, ["1", "2", "3"]);
    assert!(broker.messages("e_error").is_empty());
    endpoint.stop().await;
}

#[tokio::test(start_paused = true)]
async fn what_cannot_be_handled_is_put_aside() {
    let (storage, broker, endpoint) = setup();
    let calls = Arc::new(AtomicU32::new(0));
    let count = calls.clone();
    let handler = Recorder(move |n, _| {
        count.fetch_add(1, Ordering::Relaxed);
        std::future::ready(match n {
            1 => Err(HandlerError::retry("always")),
            _ => Err(HandlerError::permanent("never")),
        })
    });
    let endpoint = endpoint.on::<Note, _>(handler).spawn();
    soon().await;
    send(&broker, note(1)).await;
    sleep(Duration::from_secs(10)).await;
    assert_eq!(calls.swap(0, Ordering::Relaxed), 3);
    send(&broker, note(2)).await;
    sleep(Duration::from_secs(10)).await;
    assert_eq!(
        calls.load(Ordering::Relaxed),
        1,
        "a permanent error is not tried again"
    );

    let to_queue = |body: &[u8]| Parcel {
        id: Uuid::now_v7(),
        destination: Destination::Queue("e".into()),
        key: None,
        content_type: "x".into(),
        body: body.to_vec(),
    };
    broker.send(&to_queue(b"not an envelope")).await.unwrap();
    let wrong_content = format!(
        r#"{{"messageId":"{}","messageType":["urn:message:Test:Note"],"message":"x"}}"#,
        Uuid::nil()
    );
    broker
        .send(&to_queue(wrong_content.as_bytes()))
        .await
        .unwrap();
    send(&broker, Outgoing::send("e", &Echo(1)).unwrap()).await;
    sleep(Duration::from_secs(10)).await;

    assert_eq!(broker.messages("e_error").len(), 4);
    assert_eq!(broker.messages("e_skipped").len(), 1);
    assert!(broker.messages("e").is_empty());
    assert!(storage.journal().is_empty());
    endpoint.stop().await;
}

#[tokio::test(start_paused = true)]
async fn an_expired_message_is_ignored() {
    let (storage, broker, endpoint) = setup();
    let endpoint = endpoint
        .on::<Note, _>(Recorder(async |_, _| Ok(())))
        .spawn();
    soon().await;
    send(&broker, note(1).expires_in(Duration::ZERO)).await;
    send(&broker, note(2).expires_in(Duration::from_secs(60))).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(storage.journal(), ["2"]);
    assert!(broker.messages("e").is_empty());
    endpoint.stop().await;
}

struct Forward;

impl Handler<Note, MemoryStorage> for Forward {
    async fn handle(&self, Note(n): Note, context: &mut Context<MemoryStorage>) -> HandlerResult {
        context.publish(&Echo(n)).await?;
        if n == 0 {
            return Err(HandlerError::permanent("no"));
        }
        Ok(())
    }
}

#[tokio::test(start_paused = true)]
async fn messages_of_a_handler_go_out_only_if_it_succeeds() {
    let (storage, broker, endpoint) = setup();
    let endpoint = endpoint.on::<Note, _>(Forward).spawn();
    soon().await;
    send(&broker, note(0)).await;
    let id = send(&broker, note(1)).await;
    soon().await;
    let outbox = storage.outbox();
    assert_eq!(outbox.len(), 1);
    let echo = Incoming::from_slice(&outbox[0].body).unwrap();
    assert_eq!(echo.decode::<Echo>().unwrap().0, 1);
    assert_eq!(echo.conversation_id(), Some(id));
    assert_eq!(echo.initiator_id(), Some(id));
    assert_eq!(echo.source(), Some("queue:e"));

    let relay = Relay::new(storage.clone(), broker).spawn();
    soon().await;
    assert!(storage.outbox().is_empty());
    relay.stop().await;
    endpoint.stop().await;
}

/// Counts how many handlers run at the same time.
#[derive(Default)]
struct Gauge {
    now: AtomicUsize,
    most: AtomicUsize,
}

impl Gauge {
    async fn work(&self, time: Duration) {
        let now = self.now.fetch_add(1, Ordering::Relaxed) + 1;
        self.most.fetch_max(now, Ordering::Relaxed);
        sleep(time).await;
        self.now.fetch_sub(1, Ordering::Relaxed);
    }
}

#[tokio::test(start_paused = true)]
async fn the_number_of_handlers_is_limited() {
    let (storage, broker, endpoint) = setup();
    let gauge = Arc::new(Gauge::default());
    let seen = gauge.clone();
    let handler = Recorder(move |_, _| {
        let gauge = gauge.clone();
        async move {
            gauge.work(Duration::from_secs(1)).await;
            Ok(())
        }
    });
    let endpoint = endpoint.concurrency(5).on::<Note, _>(handler).spawn();
    soon().await;
    let start = Instant::now();
    for number in 0..50 {
        send(&broker, note(number)).await;
    }
    while storage.journal().len() < 50 {
        soon().await;
    }
    assert_eq!(seen.most.load(Ordering::Relaxed), 5);
    assert_eq!(start.elapsed().as_secs(), 10);

    // One key means one at a time, and other keys don't wait for it.
    seen.most.store(0, Ordering::Relaxed);
    let start = Instant::now();
    for number in 100..104 {
        send(&broker, note(number).key("same")).await;
    }
    send(&broker, note(200).key("other")).await;
    while storage.journal().len() < 55 {
        soon().await;
    }
    assert_eq!(seen.most.load(Ordering::Relaxed), 2);
    assert_eq!(start.elapsed().as_secs(), 4);
    let journal = storage.journal();
    let same: Vec<_> = journal[50..].iter().filter(|line| *line != "200").collect();
    assert_eq!(same, ["100", "101", "102", "103"]);
    endpoint.stop().await;
}

#[tokio::test(start_paused = true)]
async fn stopping_finishes_the_work_and_gives_the_rest_back() {
    let (storage, broker, endpoint) = setup();
    let handler = Recorder(async |_, _| {
        sleep(Duration::from_secs(10)).await;
        Ok(())
    });
    let endpoint = endpoint.concurrency(2).on::<Note, _>(handler).spawn();
    soon().await;
    for number in 0..5 {
        send(&broker, note(number)).await;
    }
    sleep(Duration::from_secs(1)).await;
    let start = Instant::now();
    endpoint.stop().await;
    assert_eq!(start.elapsed().as_secs(), 9);
    assert_eq!(storage.journal().len(), 2);
    assert_eq!(broker.messages("e").len(), 3);
}

#[tokio::test(start_paused = true)]
async fn a_message_does_not_overtake_one_that_comes_again() {
    let (storage, broker, endpoint) = setup();
    let first = AtomicU32::new(0);
    let connection = broker.clone();
    let handler = Recorder(move |n, _| {
        let fails = n == 1 && first.fetch_add(1, Ordering::Relaxed) == 0;
        if fails {
            // Now the message cannot be put aside, so the broker delivers it again.
            connection.disconnect();
        }
        std::future::ready(if fails {
            Err(HandlerError::permanent("no"))
        } else {
            Ok(())
        })
    });
    let endpoint = endpoint.in_order().on::<Note, _>(handler).spawn();
    soon().await;
    for number in 1..=3 {
        send(&broker, note(number).key("same")).await;
    }
    sleep(Duration::from_secs(20)).await;
    assert_eq!(storage.journal(), ["1", "2", "3"]);
    assert!(broker.messages("e_error").is_empty());
    endpoint.stop().await;
}

#[test]
#[should_panic(expected = "two handlers for Test:Note")]
fn one_handler_per_message() {
    let (_, _, endpoint) = setup();
    let _ = endpoint
        .on::<Note, _>(Recorder(async |_, _| Ok(())))
        .on::<Note, _>(Recorder(async |_, _| Ok(())));
}
