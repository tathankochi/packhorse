use std::{
    collections::HashMap,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use tokio::{
    task::JoinSet,
    time::{Instant, sleep, timeout},
};
use uuid::Uuid;

use crate::{
    parcel::{Destination, Parcel},
    storage::{Batch, Outcome, Storage, Waiter},
};

const LONG: Duration = Duration::from_secs(60);
const SHORT: Duration = Duration::from_millis(300);
/// Longer than it takes to look for other messages, on a slow computer too.
const PAUSE: Duration = Duration::from_secs(2);

/// Checks that a [`Storage`] keeps its promises.
///
/// `fresh` returns an empty storage, a new one for each call.
///
/// # Panics
///
/// If one of the promises is broken.
pub async fn check_storage<S: Storage, F: Future<Output = S>>(fresh: impl Fn() -> F) {
    keeps_what_is_committed(fresh().await).await;
    keeps_every_detail(fresh().await).await;
    gives_a_message_to_one_relay(fresh().await).await;
    keeps_the_order_of_a_key(fresh().await).await;
    keeps_the_order_of_commits(fresh().await).await;
    holds_up_only_the_key_that_failed(fresh().await).await;
    puts_a_dead_message_aside(fresh().await).await;
    ignores_a_late_relay(fresh().await).await;
    respects_the_limit(fresh().await).await;
    handles_a_message_once(fresh().await).await;
    waits_for_the_other_transaction(fresh().await).await;
    forgets_old_messages(fresh().await).await;
    wakes_up_for_a_new_message(fresh().await).await;
    works_with_many_at_once(fresh().await).await;
    lets_relays_compete(fresh().await).await;
}

fn parcel(key: Option<&str>, body: impl Into<String>) -> Parcel {
    Parcel {
        id: Uuid::now_v7(),
        destination: Destination::Topic("Test:Message".into()),
        key: key.map(str::to_owned),
        content_type: "text/plain".into(),
        body: body.into().into_bytes(),
    }
}

async fn add<S: Storage>(storage: &S, parcels: &[Parcel]) {
    let mut tx = storage.begin().await.unwrap();
    for parcel in parcels {
        storage.add(&mut tx, parcel).await.unwrap();
    }
    S::commit(tx).await.unwrap();
}

/// The bodies of a batch.
fn bodies(batch: &Batch) -> Vec<String> {
    let text = |body: &Vec<u8>| String::from_utf8(body.clone()).unwrap();
    batch
        .messages
        .iter()
        .map(|message| text(&message.parcel.body))
        .collect()
}

fn all(batch: &Batch, outcome: Outcome) -> Vec<(i64, Outcome)> {
    batch
        .messages
        .iter()
        .map(|message| (message.seq, outcome.clone()))
        .collect()
}

fn failed(retry_in: Duration) -> Outcome {
    Outcome::Failed {
        retry_in,
        error: "no".into(),
    }
}

async fn keeps_what_is_committed<S: Storage>(storage: S) {
    assert!(
        storage.claim(9, LONG).await.unwrap().is_none(),
        "a new storage is not empty"
    );

    let mut tx = storage.begin().await.unwrap();
    storage.add(&mut tx, &parcel(None, "undone")).await.unwrap();
    drop(tx);

    let mut tx = storage.begin().await.unwrap();
    storage.add(&mut tx, &parcel(None, "kept")).await.unwrap();
    assert!(
        storage.claim(9, LONG).await.unwrap().is_none(),
        "saw a message before the commit"
    );
    S::commit(tx).await.unwrap();

    let batch = storage
        .claim(9, LONG)
        .await
        .unwrap()
        .expect("a committed message");
    assert_eq!(bodies(&batch), ["kept"]);
    storage
        .settle(batch.claim, &all(&batch, Outcome::Sent))
        .await
        .unwrap();
    assert!(
        storage.claim(9, LONG).await.unwrap().is_none(),
        "a message that was sent came back"
    );
}

async fn keeps_every_detail<S: Storage>(storage: S) {
    for original in [
        Parcel {
            id: Uuid::new_v4(),
            destination: Destination::Topic("A.B:C".into()),
            key: None,
            content_type: "application/json".into(),
            body: (0..=255).collect(),
        },
        Parcel {
            id: Uuid::nil(),
            destination: Destination::Queue("it's a \"queue\" 📦".into()),
            key: Some("it's a \"key\" 📦 with spaces ".into()),
            content_type: String::new(),
            body: Vec::new(),
        },
        Parcel {
            id: Uuid::max(),
            destination: Destination::Queue("q".into()),
            key: Some(String::new()),
            content_type: "x".into(),
            body: vec![7; 300_000],
        },
    ] {
        add(&storage, std::slice::from_ref(&original)).await;
        let batch = storage.claim(9, LONG).await.unwrap().unwrap();
        assert_eq!(batch.messages.len(), 1);
        assert_eq!(batch.messages[0].parcel, original);
        assert_eq!(batch.messages[0].failures, 0);
        storage
            .settle(batch.claim, &all(&batch, Outcome::Sent))
            .await
            .unwrap();
    }
}

async fn gives_a_message_to_one_relay<S: Storage>(storage: S) {
    add(&storage, &[parcel(None, "a")]).await;
    let first = storage.claim(9, LONG).await.unwrap().unwrap();
    assert!(
        storage.claim(9, LONG).await.unwrap().is_none(),
        "two relays got the same message"
    );

    // Without an outcome the message is free again at once.
    storage.settle(first.claim, &[]).await.unwrap();
    let second = storage
        .claim(9, SHORT)
        .await
        .unwrap()
        .expect("a message that was given back");
    assert_ne!(first.claim, second.claim);
    assert_eq!(second.messages[0].failures, 0);

    // After the lease someone else gets it.
    sleep(SHORT + Duration::from_millis(100)).await;
    let third = storage
        .claim(9, LONG)
        .await
        .unwrap()
        .expect("a message whose lease is over");
    assert_eq!(bodies(&third), ["a"]);
}

async fn keeps_the_order_of_a_key<S: Storage>(storage: S) {
    let parcels = [
        parcel(Some("x"), "x1"),
        parcel(Some("y"), "y1"),
        parcel(Some("x"), "x2"),
        parcel(None, "n1"),
        parcel(Some("x"), "x3"),
        parcel(Some("y"), "y2"),
    ];
    add(&storage, &parcels).await;
    let batch = storage.claim(99, LONG).await.unwrap().unwrap();
    let mut left = bodies(&batch);
    left.retain(|body| body.starts_with('x'));
    assert_eq!(left, ["x1", "x2", "x3"], "a batch is out of order");

    // The first one of a key fails, so the ones behind it have to wait.
    let first = batch
        .messages
        .iter()
        .find(|message| message.parcel.body == b"x1")
        .unwrap();
    storage
        .settle(batch.claim, &[(first.seq, failed(PAUSE))])
        .await
        .unwrap();
    let mut seen = Vec::new();
    while let Some(batch) = storage.claim(99, LONG).await.unwrap() {
        seen.extend(bodies(&batch));
        storage
            .settle(batch.claim, &all(&batch, Outcome::Sent))
            .await
            .unwrap();
    }
    seen.sort();
    assert_eq!(
        seen,
        ["n1", "y1", "y2"],
        "a message overtook an earlier one with the same key"
    );

    sleep(PAUSE).await;
    let batch = storage
        .claim(99, LONG)
        .await
        .unwrap()
        .expect("a message that is due again");
    assert_eq!(bodies(&batch), ["x1", "x2", "x3"]);
    assert_eq!(
        batch
            .messages
            .iter()
            .map(|m| m.failures)
            .collect::<Vec<_>>(),
        [1, 0, 0]
    );
}

/// With so many keys, some that fail are next to some that don't, however a storage divides them.
async fn holds_up_only_the_key_that_failed<S: Storage>(storage: S) {
    let parcels: Vec<_> = (0..200)
        .flat_map(|key| ["1", "2"].map(|body| parcel(Some(&key.to_string()), body)))
        .collect();
    add(&storage, &parcels).await;
    let fails = |parcel: &Parcel| parcel.key.as_ref().unwrap().parse::<u32>().unwrap() % 2 == 0;

    let mut batches = Vec::new();
    while let Some(batch) = storage.claim(1000, LONG).await.unwrap() {
        batches.push(batch);
    }
    for batch in batches {
        let outcomes: Vec<_> = batch
            .messages
            .iter()
            .filter(|message| message.parcel.body == b"1" && fails(&message.parcel))
            .map(|message| (message.seq, failed(LONG)))
            .collect();
        storage.settle(batch.claim, &outcomes).await.unwrap();
    }

    let mut sent = 0;
    while let Some(batch) = storage.claim(1000, LONG).await.unwrap() {
        assert!(
            !batch.messages.iter().any(|message| fails(&message.parcel)),
            "a message overtook an earlier one with the same key"
        );
        sent += batch.messages.len();
        storage
            .settle(batch.claim, &all(&batch, Outcome::Sent))
            .await
            .unwrap();
    }
    assert_eq!(sent, 200, "a failed message held up another key");
}

/// A transaction that started earlier may be committed later. A storage can let the second one
/// wait, or use the order of the commits, but it cannot use the order in which messages were
/// added.
async fn keeps_the_order_of_commits<S: Storage>(storage: S) {
    let mut first = storage.begin().await.unwrap();
    storage
        .add(&mut first, &parcel(Some("k"), "first"))
        .await
        .unwrap();
    let other = storage.clone();
    let second = tokio::spawn(async move { add(&other, &[parcel(Some("k"), "second")]).await });
    sleep(SHORT).await;
    let expected = if second.is_finished() {
        ["second", "first"]
    } else {
        ["first", "second"]
    };
    S::commit(first).await.unwrap();
    second.await.unwrap();
    let batch = storage.claim(9, LONG).await.unwrap().unwrap();
    assert_eq!(
        bodies(&batch),
        expected,
        "messages are not in the order of the commits"
    );
}

async fn puts_a_dead_message_aside<S: Storage>(storage: S) {
    add(&storage, &[parcel(Some("k"), "1"), parcel(Some("k"), "2")]).await;
    let batch = storage.claim(1, LONG).await.unwrap().unwrap();
    assert_eq!(bodies(&batch), ["1"]);
    storage
        .settle(
            batch.claim,
            &all(&batch, Outcome::Dead { error: "no".into() }),
        )
        .await
        .unwrap();
    let batch = storage.claim(9, LONG).await.unwrap().unwrap();
    assert_eq!(bodies(&batch), ["2"]);
}

async fn ignores_a_late_relay<S: Storage>(storage: S) {
    add(&storage, &[parcel(Some("k"), "1"), parcel(Some("k"), "2")]).await;
    let late = storage.claim(9, SHORT).await.unwrap().unwrap();
    sleep(SHORT + Duration::from_millis(100)).await;
    let current = storage.claim(9, LONG).await.unwrap().unwrap();

    let [first, second] = &late.messages[..] else {
        panic!("expected two messages")
    };
    let outcomes = [(first.seq, Outcome::Sent), (second.seq, failed(LONG))];
    storage.settle(late.claim, &outcomes).await.unwrap();
    assert!(
        storage.claim(9, LONG).await.unwrap().is_none(),
        "a late relay gave back what belongs to another one"
    );
    storage.settle(current.claim, &[]).await.unwrap();
    let batch = storage
        .claim(9, LONG)
        .await
        .unwrap()
        .expect("the failure of a late relay counted");
    assert_eq!(
        bodies(&batch),
        ["2"],
        "a message that was sent is still there"
    );
    assert_eq!(
        batch.messages[0].failures, 0,
        "the failure of a late relay counted"
    );
}

async fn respects_the_limit<S: Storage>(storage: S) {
    let parcels: Vec<_> = (0..50).map(|n| parcel(None, n.to_string())).collect();
    add(&storage, &parcels).await;
    let mut seen = Vec::new();
    while let Some(batch) = storage.claim(7, LONG).await.unwrap() {
        assert!(
            (1..=7).contains(&batch.messages.len()),
            "{} messages",
            batch.messages.len()
        );
        seen.extend(bodies(&batch));
        storage
            .settle(batch.claim, &all(&batch, Outcome::Sent))
            .await
            .unwrap();
    }
    seen.sort_by_key(|body| body.parse::<u32>().unwrap());
    assert_eq!(seen, (0..50).map(|n| n.to_string()).collect::<Vec<_>>());
}

async fn handles_a_message_once<S: Storage>(storage: S) {
    let id = Uuid::now_v7();
    let mut tx = storage.begin().await.unwrap();
    assert!(storage.first_time(&mut tx, "a", id).await.unwrap());
    assert!(!storage.first_time(&mut tx, "a", id).await.unwrap());
    drop(tx);

    let mut tx = storage.begin().await.unwrap();
    assert!(
        storage.first_time(&mut tx, "a", id).await.unwrap(),
        "an undone note is still there"
    );
    S::commit(tx).await.unwrap();

    let mut tx = storage.begin().await.unwrap();
    assert!(
        !storage.first_time(&mut tx, "a", id).await.unwrap(),
        "a message was handled twice"
    );
    assert!(
        storage.first_time(&mut tx, "b", id).await.unwrap(),
        "endpoints are not separate"
    );
    assert!(
        storage
            .first_time(&mut tx, "a", Uuid::now_v7())
            .await
            .unwrap()
    );
}

async fn waits_for_the_other_transaction<S: Storage>(storage: S) {
    for commit in [true, false] {
        let id = Uuid::now_v7();
        let mut first = storage.begin().await.unwrap();
        assert!(storage.first_time(&mut first, "a", id).await.unwrap());

        let other = storage.clone();
        let second = tokio::spawn(async move {
            let mut tx = other.begin().await.unwrap();
            other.first_time(&mut tx, "a", id).await.unwrap()
        });
        sleep(Duration::from_millis(150)).await;
        assert!(
            !second.is_finished(),
            "did not wait for the open transaction"
        );
        if commit {
            S::commit(first).await.unwrap();
        } else {
            drop(first);
        }
        assert_eq!(second.await.unwrap(), !commit);
    }
}

async fn forgets_old_messages<S: Storage>(storage: S) {
    let [old, new] = [Uuid::now_v7(), Uuid::now_v7()];
    for (id, endpoint) in [(old, "a"), (old, "b"), (new, "a")] {
        if id == new {
            sleep(SHORT * 2).await;
        }
        let mut tx = storage.begin().await.unwrap();
        assert!(storage.first_time(&mut tx, endpoint, id).await.unwrap());
        S::commit(tx).await.unwrap();
    }
    assert_eq!(storage.forget("a", SHORT).await.unwrap(), 1);
    let mut tx = storage.begin().await.unwrap();
    assert!(storage.first_time(&mut tx, "a", old).await.unwrap());
    assert!(!storage.first_time(&mut tx, "a", new).await.unwrap());
    assert!(!storage.first_time(&mut tx, "b", old).await.unwrap());
}

async fn wakes_up_for_a_new_message<S: Storage>(storage: S) {
    let mut waiter = storage.waiter();
    // The first call may be used to connect.
    waiter.wait(SHORT).await;
    let start = Instant::now();
    add(&storage, &[parcel(None, "a")]).await;
    timeout(LONG, waiter.wait(LONG))
        .await
        .expect("nothing woke the waiter up");
    assert!(
        start.elapsed() < LONG / 4,
        "the waiter woke up after {:?}",
        start.elapsed()
    );
}

/// Several writers with overlapping transactions, several relays, a few failures.
async fn works_with_many_at_once<S: Storage>(storage: S) {
    const WRITERS: usize = 6;
    const EACH: usize = 40;
    let mut writers = JoinSet::new();
    for writer in 0..WRITERS {
        let storage = storage.clone();
        writers.spawn(async move {
            for n in 0..EACH {
                let key = format!("k{}", (writer + n) % 3);
                let mut tx = storage.begin().await.unwrap();
                storage
                    .add(&mut tx, &parcel(Some(&key), format!("{writer}-{n}")))
                    .await
                    .unwrap();
                storage
                    .add(&mut tx, &parcel(None, format!("free-{writer}-{n}")))
                    .await
                    .unwrap();
                sleep(Duration::from_millis(fastrand::u64(0..3))).await;
                if n % 10 == 9 {
                    drop(tx);
                } else {
                    S::commit(tx).await.unwrap();
                }
            }
        });
    }
    let mut relays = JoinSet::new();
    for _ in 0..4 {
        let storage = storage.clone();
        relays.spawn(async move {
            let mut sent = Vec::new();
            let mut idle = 0;
            while idle < 20 {
                let Some(batch) = storage.claim(5, LONG).await.unwrap() else {
                    idle += 1;
                    sleep(Duration::from_millis(20)).await;
                    continue;
                };
                idle = 0;
                let mut outcomes = Vec::new();
                let mut waiting: Vec<Option<String>> = Vec::new();
                for message in &batch.messages {
                    let key = message.parcel.key.clone();
                    if key.is_some() && waiting.contains(&key) {
                        continue;
                    }
                    if fastrand::u8(0..10) == 0 {
                        outcomes.push((message.seq, failed(Duration::from_millis(5))));
                        waiting.push(key);
                    } else {
                        outcomes.push((message.seq, Outcome::Sent));
                        // The time tells how the messages of different relays follow each other.
                        sent.push((
                            std::time::Instant::now(),
                            message.seq,
                            message.parcel.clone(),
                        ));
                    }
                }
                storage.settle(batch.claim, &outcomes).await.unwrap();
            }
            sent
        });
    }
    while let Some(writer) = writers.join_next().await {
        writer.unwrap();
    }
    let mut sent: Vec<_> = relays.join_all().await.into_iter().flatten().collect();
    sent.sort_by_key(|(at, ..)| *at);
    assert_eq!(
        sent.len(),
        WRITERS * EACH * 2 * 9 / 10,
        "messages are missing or came twice"
    );
    let mut last = HashMap::new();
    for (_, seq, parcel) in sent {
        if let Some(key) = parcel.key
            && let Some(before) = last.insert(key.clone(), seq)
        {
            assert!(
                before < seq,
                "messages with the key {key} were taken out of order"
            );
        }
    }
}

/// Many relays want the messages of a single key. One that looks for work while another one
/// finishes its batch must not get what that one has just sent.
async fn lets_relays_compete<S: Storage>(storage: S) {
    const MESSAGES: usize = 5000;
    let mut relays = JoinSet::new();
    let added = Arc::new(AtomicBool::new(false));
    for _ in 0..6 {
        let (storage, added) = (storage.clone(), added.clone());
        relays.spawn(async move {
            let mut taken = Vec::new();
            let mut idle = 0;
            while idle < 20 {
                let Some(batch) = storage.claim(100, LONG).await.unwrap() else {
                    idle += u32::from(added.load(Ordering::Relaxed));
                    sleep(Duration::from_millis(5)).await;
                    continue;
                };
                idle = 0;
                storage
                    .settle(batch.claim, &all(&batch, Outcome::Sent))
                    .await
                    .unwrap();
                taken.extend(batch.messages.iter().map(|message| message.seq));
            }
            taken
        });
    }
    // The relays had nothing to do for a while. A database may have made its plans for that.
    sleep(Duration::from_millis(200)).await;
    let parcels: Vec<_> = (0..MESSAGES)
        .map(|n| parcel(Some("k"), n.to_string()))
        .collect();
    add(&storage, &parcels).await;
    added.store(true, Ordering::Relaxed);

    let mut taken: Vec<_> = relays.join_all().await.into_iter().flatten().collect();
    let all = taken.len();
    taken.sort_unstable();
    taken.dedup();
    assert_eq!(taken.len(), MESSAGES, "messages are missing");
    assert_eq!(all, MESSAGES, "relays got messages that were sent before");
}
