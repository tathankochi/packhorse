//! Talks to the real MassTransit. Needs RabbitMQ 4 and the program in `interop/masstransit`:
//!
//! ```text
//! dotnet build interop/masstransit -o interop/masstransit/bin/test
//! PACKHORSE_RABBITMQ=amqp://guest:guest@localhost:5672 \
//! PACKHORSE_MASSTRANSIT=interop/masstransit/bin/test/Interop.dll \
//! cargo test -p packhorse --all-features --test masstransit -- --ignored
//! ```

use std::{env, process::Stdio, time::Duration};

use packhorse::{
    Broker, Context, Delivery, Endpoint, Handler, HandlerError, HandlerResult, Message, Outgoing,
    QueueSpec, RabbitMq, Subscription, testing::MemoryStorage,
};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader, Lines},
    process::{Child, ChildStdin, ChildStdout, Command},
    time::{sleep, timeout},
};
use uuid::Uuid;

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderPlaced {
    order_id: Uuid,
    customer: String,
    total: Value,
    big: i64,
    placed_at: String,
    note: Option<String>,
    lines: Vec<OrderLine>,
    kind: Value,
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderLine {
    product: String,
    count: i32,
}

impl Message for OrderPlaced {
    const NAME: &'static str = "Contracts.Orders:OrderPlaced";
}

/// An interface in .NET. MassTransit delivers `OrderPlaced` to those who want this one, too.
#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderEvent {
    order_id: Uuid,
}

impl Message for OrderEvent {
    const NAME: &'static str = "Contracts.Orders:IOrderEvent";
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ShipOrder {
    order_id: Uuid,
}

impl Message for ShipOrder {
    const NAME: &'static str = "Contracts.Orders:ShipOrder";
}

/// Writes down what it gets.
struct Recorder;

impl<M: Message + std::fmt::Debug> Handler<M, MemoryStorage> for Recorder {
    async fn handle(&self, message: M, context: &mut Context<MemoryStorage>) -> HandlerResult {
        let incoming = context.incoming();
        let line = json!({
            "id": incoming.id(),
            "correlation": incoming.correlation_id(),
            "conversation": incoming.conversation_id(),
            "tenant": incoming.header("tenant"),
            "sent": incoming.sent_at().is_some(),
            "names": incoming.names(),
            "message": message,
        });
        context.db().write(line.to_string());
        Ok(())
    }
}

/// The program in `interop/masstransit`.
struct DotNet {
    process: Child,
    input: ChildStdin,
    output: Lines<BufReader<ChildStdout>>,
}

impl DotNet {
    async fn start(rabbitmq: &str, prefix: &str, quorum: bool) -> Self {
        let program = env::var("PACKHORSE_MASSTRANSIT").expect("PACKHORSE_MASSTRANSIT is not set");
        let mut process = Command::new("dotnet")
            .args([
                &program,
                &rabbitmq.replacen("amqp://", "rabbitmq://", 1),
                prefix,
            ])
            .args(quorum.then_some("quorum"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .kill_on_drop(true)
            .spawn()
            .expect("cannot start dotnet");
        let input = process.stdin.take().unwrap();
        let output = BufReader::new(process.stdout.take().unwrap()).lines();
        let mut dotnet = Self {
            process,
            input,
            output,
        };
        dotnet.wait_for("READY").await;
        dotnet
    }

    /// The rest of the next line that starts like this.
    async fn wait_for(&mut self, start: &str) -> String {
        timeout(Duration::from_secs(20), async {
            loop {
                let line = self
                    .output
                    .next_line()
                    .await
                    .unwrap()
                    .expect("the program ended");
                if let Some(rest) = line.strip_prefix(start) {
                    return rest.trim().to_owned();
                }
                println!("dotnet: {line}");
            }
        })
        .await
        .unwrap_or_else(|_| panic!("no {start} from the program"))
    }

    async fn tell(&mut self, command: &str) {
        self.input
            .write_all(format!("{command}\n").as_bytes())
            .await
            .unwrap();
        self.input.flush().await.unwrap();
        self.wait_for("DONE").await;
    }

    /// Lets the program end by itself.
    async fn stop(self) {
        let Self {
            mut process,
            input,
            output,
        } = self;
        drop(input);
        timeout(Duration::from_secs(30), process.wait())
            .await
            .expect("the program does not end")
            .unwrap();
        drop(output);
    }

    async fn received(&mut self) -> Value {
        serde_json::from_str(&self.wait_for("RECEIVED").await).unwrap()
    }
}

async fn journal(storage: &MemoryStorage, lines: usize) -> Vec<Value> {
    for _ in 0..200 {
        let journal = storage.journal();
        if journal.len() >= lines {
            return journal
                .iter()
                .map(|line| serde_json::from_str(line).unwrap())
                .collect();
        }
        sleep(Duration::from_millis(50)).await;
    }
    panic!("only got {:?}", storage.journal());
}

#[tokio::test]
#[ignore = "needs .NET and RabbitMQ"]
async fn both_sides_understand_each_other() {
    let address = env::var("PACKHORSE_RABBITMQ").expect("PACKHORSE_RABBITMQ is not set");
    let prefix = format!("interop-{}", Uuid::now_v7().simple());
    let rabbit = RabbitMq::new(&address).unwrap();
    let mut dotnet = DotNet::start(&address, &prefix, false).await;
    let storage = MemoryStorage::new();
    let endpoint = Endpoint::new(format!("{prefix}-rust"), storage.clone(), rabbit.clone())
        .on::<OrderPlaced, _>(Recorder)
        .on::<ShipOrder, _>(Recorder)
        .spawn();
    let events = MemoryStorage::new();
    let event_endpoint = Endpoint::new(format!("{prefix}-events"), events.clone(), rabbit.clone())
        .on::<OrderEvent, _>(Recorder)
        .spawn();
    sleep(Duration::from_secs(1)).await;

    // An event from here: MassTransit and our own endpoint get it.
    let order = OrderPlaced {
        order_id: Uuid::new_v4(),
        customer: "Zoë \"Z\" 📦".into(),
        total: json!(12.5),
        big: 9_007_199_254_740_993,
        placed_at: "2026-01-02T03:04:05Z".into(),
        note: None,
        lines: vec![OrderLine {
            product: "box".into(),
            count: 2,
        }],
        kind: json!(1),
    };
    let correlation = Uuid::new_v4();
    let event = Outgoing::publish(&order)
        .unwrap()
        .correlation_id(correlation)
        .header("tenant", "acme")
        .key("customer-1");
    let id = event.message_id();
    rabbit.send(&event.into_parcel()).await.unwrap();
    let received = dotnet.received().await;
    println!("{received:#}");
    assert_eq!(received["type"], "OrderPlaced");
    assert_eq!(received["messageId"], json!(id));
    assert_eq!(received["conversationId"], json!(id));
    assert_eq!(received["correlationId"], json!(correlation));
    assert_eq!(received["tenant"], "acme");
    assert!(received["sent"].is_string());
    let message = &received["message"];
    assert_eq!(message["OrderId"], json!(order.order_id));
    assert_eq!(message["Customer"], json!(order.customer));
    assert_eq!(message["Total"], json!(12.5));
    assert_eq!(message["Big"], json!(order.big));
    assert_eq!(message["PlacedAt"], "2026-01-02T03:04:05Z");
    assert_eq!(message["Lines"][0]["Count"], 2);
    assert_eq!(message["Kind"], 1);
    assert_eq!(journal(&storage, 1).await[0]["id"], json!(id));

    // An event from there, with everything that belongs to it.
    let id = Uuid::new_v4();
    dotnet.tell(&format!("publish {id}")).await;
    let ours = journal(&storage, 2).await.remove(1);
    println!("{ours:#}");
    assert_eq!(ours["id"], json!(id));
    assert_eq!(ours["correlation"], json!(id));
    assert!(ours["conversation"].is_string());
    assert_eq!(ours["tenant"], "acme");
    assert_eq!(ours["sent"], true);
    assert_eq!(
        ours["names"],
        json!([
            "Contracts.Orders:OrderPlaced",
            "Contracts.Orders:IOrderEvent"
        ])
    );
    assert_eq!(ours["message"]["orderId"], json!(id));
    assert_eq!(ours["message"]["customer"], json!(order.customer));
    assert_eq!(ours["message"]["big"], json!(order.big));
    assert_eq!(
        ours["message"]["lines"],
        json!([{"product": "box", "count": 2}])
    );
    // The endpoint that wants the interface got this one, but not ours, which only has one name.
    let events = journal(&events, 1).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0]["message"]["orderId"], json!(id));

    // Commands in both directions.
    let ship = ShipOrder {
        order_id: Uuid::new_v4(),
    };
    let command = Outgoing::send(&format!("{prefix}-dotnet"), &ship).unwrap();
    rabbit.send(&command.into_parcel()).await.unwrap();
    loop {
        // The event that it published itself comes first.
        let received = dotnet.received().await;
        if received["type"] == "ShipOrder" {
            assert_eq!(received["message"]["OrderId"], json!(ship.order_id));
            break;
        }
    }
    let id = Uuid::new_v4();
    dotnet
        .tell(&format!("send {id} exchange:{prefix}-rust"))
        .await;
    let ours = journal(&storage, 3).await.remove(2);
    assert_eq!(ours["message"]["orderId"], json!(id));

    endpoint.stop().await;
    event_endpoint.stop().await;
}

/// Cannot do its work.
struct Failing;

impl Handler<ShipOrder, MemoryStorage> for Failing {
    async fn handle(&self, _: ShipOrder, _: &mut Context<MemoryStorage>) -> HandlerResult {
        Err(HandlerError::permanent("no more boxes"))
    }
}

/// Moving a service: Rust takes over the queues of a .NET service, while others send to them as
/// before, and gives them back.
async fn take_over(quorum: bool) {
    let address = env::var("PACKHORSE_RABBITMQ").expect("PACKHORSE_RABBITMQ is not set");
    let prefix = format!("interop-{}", Uuid::now_v7().simple());
    let rabbit = RabbitMq::new(&address).unwrap();
    let other = format!("{prefix}-sender");
    let (mut dotnet, mut sender) = tokio::join!(
        DotNet::start(&address, &prefix, quorum),
        DotNet::start(&address, &other, false),
    );
    let storage = MemoryStorage::new();
    let endpoint = Endpoint::new(format!("{prefix}-dotnet"), storage.clone(), rabbit.clone())
        .on::<ShipOrder, _>(Recorder)
        .on::<OrderPlaced, _>(Recorder)
        .spawn();
    sleep(Duration::from_secs(1)).await;

    // Both are there: each message goes to one of them.
    // MassTransit cannot send to `queue:NAME` when that is a quorum queue, not even its own.
    let kind = if quorum { "exchange" } else { "queue" };
    let to_queue = |name: &str| format!("send {} {kind}:{prefix}-{name}", Uuid::new_v4());
    for _ in 0..10 {
        sender.tell(&to_queue("dotnet")).await;
    }
    dotnet.received().await;
    assert!(journal(&storage, 1).await.len() < 10);
    dotnet.stop().await;

    // The .NET service is gone.
    let before = storage.journal().len();
    for _ in 0..10 {
        sender.tell(&to_queue("dotnet")).await;
    }
    journal(&storage, before + 10).await;
    endpoint.stop().await;

    // This library makes the error queue, and a message fails here.
    make_queue(&rabbit, &format!("{prefix}-failing")).await;
    let failing = Endpoint::new(format!("{prefix}-failing"), storage.clone(), rabbit.clone())
        .on::<ShipOrder, _>(Failing)
        .spawn();
    sender.tell(&to_queue("failing")).await;
    let mut errors = rabbit
        .subscribe(&QueueSpec::new(format!("{prefix}-failing_error")))
        .await
        .unwrap();
    next(&mut errors).await;
    failing.stop().await;

    // Back again: MassTransit can use both its own queue and that error queue.
    let mut dotnet = DotNet::start(&address, &prefix, quorum).await;
    sender.tell(&to_queue("dotnet")).await;
    dotnet.received().await;
    sender.tell(&to_queue("failing")).await;
    dotnet.wait_for("FAILING").await;
    next(&mut errors).await;
}

/// Makes the queues of an endpoint, or finds them, without waiting for the endpoint to start.
async fn make_queue(rabbit: &RabbitMq, name: &str) {
    let subscription = rabbit.subscribe(&QueueSpec::new(name)).await.unwrap();
    subscription.close().await;
}

async fn next(errors: &mut <RabbitMq as Broker>::Subscription) {
    let delivery = timeout(Duration::from_secs(20), errors.next())
        .await
        .expect("no message in the error queue")
        .unwrap();
    delivery.finish().await.unwrap();
}

#[tokio::test]
#[ignore = "needs .NET and RabbitMQ"]
async fn classic_queues_can_be_taken_over() {
    take_over(false).await;
}

#[tokio::test]
#[ignore = "needs .NET and RabbitMQ"]
async fn quorum_queues_can_be_taken_over() {
    take_over(true).await;
}

/// `queue:NAME` makes MassTransit declare the queue without settings.
#[tokio::test]
#[ignore = "needs .NET and RabbitMQ"]
async fn masstransit_can_send_to_a_queue_made_for_it() {
    let address = env::var("PACKHORSE_RABBITMQ").expect("PACKHORSE_RABBITMQ is not set");
    let prefix = format!("interop-{}", Uuid::now_v7().simple());
    let rabbit = RabbitMq::new(&address).unwrap().masstransit_queues();
    let storage = MemoryStorage::new();
    make_queue(&rabbit, &format!("{prefix}-rust")).await;
    let endpoint = Endpoint::new(format!("{prefix}-rust"), storage.clone(), rabbit)
        .on::<ShipOrder, _>(Recorder)
        .spawn();
    let mut dotnet = DotNet::start(&address, &prefix, false).await;
    let id = Uuid::new_v4();
    dotnet.tell(&format!("send {id} queue:{prefix}-rust")).await;
    assert_eq!(journal(&storage, 1).await[0]["id"], json!(id));
    endpoint.stop().await;
}
