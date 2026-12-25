//! Needs RabbitMQ 4. Set `PACKHORSE_RABBITMQ` to its address, for example
//! `amqp://guest:guest@localhost:5672`.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::{BasicGetOptions, QueueDeclareOptions},
    types::{AMQPValue, FieldTable},
};
use packhorse_core::{
    Aside, Broker, Delivery, Destination, Parcel, QueueSpec, SendError, Subscription,
};
use packhorse_rabbitmq::{RabbitMq, RabbitSubscription};
use tokio::{
    io::copy_bidirectional,
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinSet,
    time::{sleep, timeout},
};
use uuid::Uuid;

fn address() -> String {
    std::env::var("PACKHORSE_RABBITMQ").expect("PACKHORSE_RABBITMQ is not set")
}

/// A name that no other test uses.
fn unique(name: &str) -> String {
    format!("test-{}-{name}", Uuid::now_v7().simple())
}

fn spec(name: &str, topic: &str) -> QueueSpec {
    let mut spec = QueueSpec::new(name);
    spec.topics = vec![topic.into()];
    spec
}

fn parcel(destination: Destination, body: impl Into<Vec<u8>>) -> Parcel {
    Parcel {
        id: Uuid::now_v7(),
        destination,
        key: None,
        content_type: "text/plain".into(),
        body: body.into(),
    }
}

fn event(topic: &str, body: impl Into<Vec<u8>>) -> Parcel {
    parcel(Destination::Topic(topic.into()), body)
}

type Received = <RabbitSubscription as Subscription>::Delivery;

async fn next(subscription: &mut RabbitSubscription) -> Received {
    timeout(Duration::from_secs(20), subscription.next())
        .await
        .expect("no message came")
        .expect("the connection was lost")
}

async fn next_body(subscription: &mut RabbitSubscription) -> String {
    let delivery = next(subscription).await;
    let body = String::from_utf8(delivery.body().to_vec()).unwrap();
    delivery.finish().await.unwrap();
    body
}

async fn nothing_comes(subscription: &mut RabbitSubscription) {
    let next = timeout(Duration::from_millis(300), subscription.next()).await;
    assert!(next.is_err(), "got {next:?}");
}

async fn plain_channel() -> Channel {
    let connection = Connection::connect(&address(), ConnectionProperties::default())
        .await
        .unwrap();
    connection.create_channel().await.unwrap()
}

/// Takes a message from a queue without this library.
async fn get(queue: &str) -> (Vec<u8>, BasicProperties) {
    let channel = plain_channel().await;
    for _ in 0..100 {
        let options = BasicGetOptions { no_ack: true };
        if let Some(message) = channel.basic_get(queue.into(), options).await.unwrap() {
            return (message.data.clone(), message.properties.clone());
        }
        sleep(Duration::from_millis(100)).await;
    }
    panic!("no message in {queue}");
}

#[tokio::test(flavor = "multi_thread")]
async fn every_endpoint_gets_a_copy() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let (topic, a, b) = (unique("Topic"), unique("a"), unique("b"));
    // No one wants it yet, and that is fine.
    rabbit.send(&event(&topic, "too early")).await.unwrap();

    let mut on_a = rabbit.subscribe(&spec(&a, &topic)).await.unwrap();
    let mut on_b = rabbit.subscribe(&spec(&b, &topic)).await.unwrap();
    let mut message = event(&topic, "hello");
    message.key = Some("key 📦 ".repeat(100));
    rabbit.send(&message).await.unwrap();
    rabbit
        .send(&parcel(Destination::Queue(b.clone()), "only b"))
        .await
        .unwrap();

    for subscription in [&mut on_a, &mut on_b] {
        let delivery = next(subscription).await;
        assert_eq!(delivery.body(), b"hello");
        assert_eq!(delivery.key(), message.key.as_deref());
        delivery.finish().await.unwrap();
    }
    assert_eq!(next_body(&mut on_b).await, "only b");
    nothing_comes(&mut on_a).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_queue_is_the_fault_of_the_message() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    for queue in [unique("missing"), "x".repeat(300)] {
        let result = rabbit.send(&parcel(Destination::Queue(queue), "x")).await;
        assert!(matches!(result, Err(SendError::Refused(_))), "{result:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_is_too_large_does_not_hurt_others() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let topic = unique("Topic");
    let mut subscription = rabbit.subscribe(&spec(&unique("q"), &topic)).await.unwrap();
    let mut tasks = JoinSet::new();
    for number in 0..30 {
        let (rabbit, topic) = (rabbit.clone(), topic.clone());
        tasks.spawn(async move {
            let large = number == 7;
            let body = if large {
                vec![b'x'; 17 << 20]
            } else {
                number.to_string().into_bytes()
            };
            let result = rabbit.send(&event(&topic, body)).await;
            match result {
                Ok(()) => assert!(!large),
                Err(SendError::Refused(_)) => assert!(large, "refused the wrong message"),
                Err(error) => panic!("{number}: {error}"),
            }
        });
    }
    tasks.join_all().await;
    let mut seen = std::collections::BTreeSet::new();
    while seen.len() < 29 {
        // Some may come twice.
        seen.insert(next_body(&mut subscription).await.parse::<u32>().unwrap());
    }
    assert!(!seen.contains(&7));
}

#[tokio::test(flavor = "multi_thread")]
async fn unfinished_messages_come_again_in_order() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let (topic, queue) = (unique("Topic"), unique("q"));
    let spec = spec(&queue, &topic);
    let mut subscription = rabbit.subscribe(&spec).await.unwrap();
    for number in 0..5 {
        rabbit
            .send(&event(&topic, number.to_string()))
            .await
            .unwrap();
    }
    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(next(&mut subscription).await);
    }
    held.remove(0).finish().await.unwrap();
    drop(subscription);

    let mut subscription = rabbit.subscribe(&spec).await.unwrap();
    for number in 1..5 {
        assert_eq!(next_body(&mut subscription).await, number.to_string());
    }
    nothing_comes(&mut subscription).await;
    for delivery in held {
        assert!(
            delivery.finish().await.is_err(),
            "finished a message of a closed connection"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_can_be_put_aside() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let (topic, queue) = (unique("Topic"), unique("q"));
    let mut subscription = rabbit.subscribe(&spec(&queue, &topic)).await.unwrap();
    let mut message = event(&topic, "bad");
    message.key = Some("k".into());
    rabbit.send(&message).await.unwrap();
    rabbit.send(&event(&topic, "strange")).await.unwrap();

    let why = Aside::Failed {
        error: "it broke 📦".into(),
    };
    next(&mut subscription).await.put_aside(&why).await.unwrap();
    next(&mut subscription)
        .await
        .put_aside(&Aside::Skipped)
        .await
        .unwrap();
    nothing_comes(&mut subscription).await;

    let text = |properties: &BasicProperties, name: &str| {
        let headers = properties.headers().clone().unwrap();
        headers
            .inner()
            .get(name)
            .map(|value| value.as_long_string().unwrap().to_string())
    };
    let (body, properties) = get(&format!("{queue}_error")).await;
    assert_eq!(body, b"bad");
    assert_eq!(
        properties.message_id().as_ref().unwrap().as_str(),
        message.id.to_string()
    );
    assert_eq!(text(&properties, "MT-Reason").unwrap(), "fault");
    assert_eq!(
        text(&properties, "MT-Fault-Message").unwrap(),
        "it broke 📦"
    );
    assert_eq!(text(&properties, "packhorse-key").unwrap(), "k");
    let (body, properties) = get(&format!("{queue}_skipped")).await;
    assert_eq!(body, b"strange");
    assert_eq!(text(&properties, "MT-Reason").unwrap(), "dead-letter");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queue_of_someone_else_is_used_as_it_is() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let (topic, queue) = (unique("Topic"), unique("q"));
    let options = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    let mut settings = FieldTable::default();
    settings.insert(
        "x-queue-type".into(),
        AMQPValue::LongString("classic".into()),
    );
    plain_channel()
        .await
        .queue_declare(queue.as_str().into(), options, settings)
        .await
        .unwrap();

    let mut subscription = rabbit.subscribe(&spec(&queue, &topic)).await.unwrap();
    rabbit.send(&event(&topic, "hello")).await.unwrap();
    assert_eq!(next_body(&mut subscription).await, "hello");

    // But not when the order of the messages depends on its settings.
    let mut spec = spec(&queue, &topic);
    spec.single_active = true;
    let error = rabbit.subscribe(&spec).await.unwrap_err();
    assert!(
        error.to_string().contains("exists with other settings"),
        "{error}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn only_one_consumer_is_active() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let topic = unique("Topic");
    let mut spec = spec(&unique("q"), &topic);
    spec.single_active = true;
    let mut first = rabbit.subscribe(&spec).await.unwrap();
    let mut second = rabbit.subscribe(&spec).await.unwrap();
    for number in 0..4 {
        rabbit
            .send(&event(&topic, number.to_string()))
            .await
            .unwrap();
    }
    assert_eq!(next_body(&mut first).await, "0");
    let _unfinished = next(&mut first).await;
    nothing_comes(&mut second).await;
    drop(first);
    for number in 1..4 {
        assert_eq!(next_body(&mut second).await, number.to_string());
    }
}

/// The next consumer must not get later messages before those that the last one did not finish.
#[tokio::test(flavor = "multi_thread")]
async fn the_next_consumer_goes_on_where_the_last_one_stopped() {
    let rabbit = RabbitMq::new(&address()).unwrap();
    let topic = unique("Topic");
    let mut spec = spec(&unique("q"), &topic);
    spec.single_active = true;
    spec.prefetch = 3;
    let mut current = rabbit.subscribe(&spec).await.unwrap();
    for number in 0..40 {
        rabbit
            .send(&event(&topic, number.to_string()))
            .await
            .unwrap();
    }
    for round in 0..10 {
        let mut standby = rabbit.subscribe(&spec).await.unwrap();
        assert_eq!(next_body(&mut current).await, (round * 2).to_string());
        assert_eq!(next_body(&mut current).await, (round * 2 + 1).to_string());
        // Someone still works on this one.
        let unfinished = next(&mut current).await;
        drop(current);
        let first = next(&mut standby).await;
        assert_eq!(
            String::from_utf8_lossy(first.body()),
            String::from_utf8_lossy(unfinished.body())
        );
        // Start the next round with the same message.
        drop(standby);
        current = rabbit.subscribe(&spec).await.unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_message_that_makes_the_program_crash_ends_in_the_error_queue() {
    let rabbit = RabbitMq::new(&address()).unwrap().delivery_limit(3);
    let (topic, queue) = (unique("Topic"), unique("q"));
    let spec = spec(&queue, &topic);
    let mut subscription = rabbit.subscribe(&spec).await.unwrap();
    rabbit.send(&event(&topic, "poison")).await.unwrap();
    let mut deliveries = 0;
    while let Ok(delivery) = timeout(Duration::from_secs(2), subscription.next()).await {
        assert_eq!(delivery.unwrap().body(), b"poison");
        deliveries += 1;
        assert!(deliveries < 20, "it never ends");
        subscription = rabbit.subscribe(&spec).await.unwrap();
    }
    assert!(deliveries >= 3, "{deliveries}");
    assert_eq!(get(&format!("{queue}_error")).await.0, b"poison");
}

/// Sits between the client and the server, and can cut the connections.
struct Proxy {
    address: String,
    cut: watch::Sender<u32>,
    open: Arc<AtomicBool>,
}

impl Proxy {
    async fn start() -> Self {
        let address = address();
        let (credentials, server) = address
            .trim_start_matches("amqp://")
            .split_once('@')
            .unwrap();
        let server = server.split('/').next().unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("amqp://{credentials}@{}", listener.local_addr().unwrap());
        let (cut, _) = watch::channel(0);
        let open = Arc::new(AtomicBool::new(true));
        let proxy = Self {
            address,
            cut: cut.clone(),
            open: open.clone(),
        };
        tokio::spawn(async move {
            loop {
                let (mut client, _) = listener.accept().await.unwrap();
                if !open.load(Ordering::Relaxed) {
                    continue;
                }
                let (server, mut cut) = (server.clone(), cut.subscribe());
                tokio::spawn(async move {
                    let mut server = TcpStream::connect(server).await.unwrap();
                    tokio::select! {
                        _ = copy_bidirectional(&mut client, &mut server) => {}
                        _ = cut.changed() => {}
                    }
                });
            }
        });
        proxy
    }

    fn cut(&self) {
        self.cut.send_modify(|cuts| *cuts += 1);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn connects_again_after_the_network_was_away() {
    let proxy = Proxy::start().await;
    let rabbit = RabbitMq::new(&proxy.address).unwrap();
    let topic = unique("Topic");
    let spec = spec(&unique("q"), &topic);
    let mut subscription = rabbit.subscribe(&spec).await.unwrap();
    rabbit.send(&event(&topic, "before")).await.unwrap();
    let held = next(&mut subscription).await;

    proxy.open.store(false, Ordering::Relaxed);
    proxy.cut();
    let lost = timeout(Duration::from_secs(5), subscription.next()).await;
    assert!(lost.expect("did not notice").is_none());
    assert!(held.finish().await.is_err());
    let result = rabbit.send(&event(&topic, "during")).await;
    assert!(
        matches!(result, Err(SendError::Unavailable(_))),
        "{result:?}"
    );
    assert!(
        timeout(Duration::from_secs(1), rabbit.ready())
            .await
            .is_err()
    );

    proxy.open.store(true, Ordering::Relaxed);
    timeout(Duration::from_secs(20), rabbit.ready())
        .await
        .expect("did not connect again");
    rabbit.send(&event(&topic, "after")).await.unwrap();
    let mut subscription = rabbit.subscribe(&spec).await.unwrap();
    assert_eq!(next_body(&mut subscription).await, "before");
    assert_eq!(next_body(&mut subscription).await, "after");
}

#[test]
fn a_wrong_address_is_noticed_at_once() {
    for address in ["", "localhost", "http://localhost"] {
        assert!(RabbitMq::new(address).is_err(), "{address}");
    }
}
