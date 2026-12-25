use std::{mem::ManuallyDrop, sync::Arc};

use futures_util::StreamExt;
use lapin::{
    Channel, Consumer,
    options::*,
    protocol::constants::REPLY_SUCCESS,
    types::{AMQPValue, FieldTable},
};
use packhorse_core::{Aside, BoxError, Delivery, QueueSpec, Subscription};
use tokio::{runtime::Handle, time::timeout};
use tracing::{debug, warn};

use crate::{
    KEY_HEADER, Problem, Shared,
    link::{Link, TIMEOUT, declare_fanout},
    send::{Arrived, publish},
    short,
};

pub(crate) async fn subscribe(
    shared: &Arc<Shared>,
    queue: &QueueSpec,
) -> Result<RabbitSubscription, BoxError> {
    let link = &shared.receiving;
    let name = short(&queue.name)?;
    let error_queue = format!(
        "{name}{}",
        Aside::Failed {
            error: String::new()
        }
        .suffix()
    );
    let setup = declare_main(shared, queue, &error_queue).await?;
    declare_aside(link, &error_queue, setup).await?;

    let channel = link.own_channel().await?;
    declare_fanout(&channel, &queue.name).await?;
    let none = FieldTable::default;
    channel
        .queue_bind(
            name.clone(),
            name.clone(),
            "".into(),
            Default::default(),
            none(),
        )
        .await?;
    for topic in &queue.topics {
        declare_fanout(&channel, topic).await?;
        channel
            .exchange_bind(
                name.clone(),
                short(topic)?,
                "".into(),
                Default::default(),
                none(),
            )
            .await?;
    }
    channel
        .basic_qos(queue.prefetch, BasicQosOptions::default())
        .await?;
    let consumer = channel
        .basic_consume(name, "".into(), BasicConsumeOptions::default(), none())
        .await?;
    Ok(RabbitSubscription {
        shared: shared.clone(),
        queue: queue.name.clone(),
        setup,
        open: Some((channel, consumer)),
    })
}

/// How the queue of an endpoint was made.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Setup {
    /// By this library: several servers have the messages, and deliveries are counted.
    Own,
    /// By MassTransit when nothing is configured.
    Plain,
    /// By MassTransit with `SetQuorumQueue`.
    Quorum,
    /// By someone else.
    Other,
}

/// Makes sure that the queue of an endpoint is there. One that exists is used as it is.
async fn declare_main(
    shared: &Shared,
    queue: &QueueSpec,
    error_queue: &str,
) -> Result<Setup, BoxError> {
    let link = &shared.receiving;
    let name = &queue.name;
    if queue.single_active {
        return match try_declare(link, name, own(shared, queue, error_queue)).await? {
            Ok(()) => Ok(Setup::Own),
            Err(error) => Err(format!(
                "the queue {name} exists with other settings, but an endpoint that works in \
                 order needs a queue with its own settings, delete the queue or use another \
                 name: {error}"
            )
            .into()),
        };
    }
    let mut setups = [Setup::Own, Setup::Plain, Setup::Quorum];
    if shared.settings.masstransit_queues {
        setups.swap(0, 1);
    }
    for setup in setups {
        let settings = match setup {
            Setup::Own => own(shared, queue, error_queue),
            Setup::Plain | Setup::Other => FieldTable::default(),
            Setup::Quorum => quorum(),
        };
        match try_declare(link, name, settings).await? {
            Ok(()) => return Ok(setup),
            Err(error) => debug!(queue = name, ?setup, %error, "the queue has other settings"),
        }
    }
    check_exists(link, name).await?;
    Ok(Setup::Other)
}

/// Makes sure that a queue for messages that are put aside is there. If it is new, it is made in
/// the same way as the queue of the endpoint, because MassTransit does that, too, and refuses to
/// work with a queue that was made in another way.
async fn declare_aside(link: &Link, name: &str, setup: Setup) -> Result<(), BoxError> {
    let settings = match setup {
        Setup::Plain => FieldTable::default(),
        Setup::Own | Setup::Quorum | Setup::Other => quorum(),
    };
    if try_declare(link, name, settings).await?.is_err() {
        check_exists(link, name).await?;
    }
    Ok(())
}

/// The settings of a queue that keeps its messages when a server is lost.
fn quorum() -> FieldTable {
    let mut settings = FieldTable::default();
    settings.insert(
        "x-queue-type".into(),
        AMQPValue::LongString("quorum".into()),
    );
    settings
}

fn own(shared: &Shared, queue: &QueueSpec, error_queue: &str) -> FieldTable {
    let mut settings = quorum();
    let mut set = |name: &str, value| {
        settings.insert(name.into(), value);
    };
    // Without a place to go, a message that is over the limit would be thrown away.
    let limit = shared.settings.delivery_limit;
    set("x-delivery-limit", AMQPValue::LongLongInt(limit.into()));
    set("x-dead-letter-exchange", AMQPValue::LongString("".into()));
    set(
        "x-dead-letter-routing-key",
        AMQPValue::LongString(error_queue.into()),
    );
    set(
        "x-dead-letter-strategy",
        AMQPValue::LongString("at-least-once".into()),
    );
    set("x-overflow", AMQPValue::LongString("reject-publish".into()));
    if queue.single_active {
        set("x-single-active-consumer", AMQPValue::Boolean(true));
    }
    settings
}

const DURABLE: QueueDeclareOptions = QueueDeclareOptions {
    durable: true,
    passive: false,
    exclusive: false,
    auto_delete: false,
    nowait: false,
};

/// Creates a queue unless it exists. The inner error says that the server refused this, usually
/// because the queue exists with other settings.
async fn try_declare(
    link: &Link,
    name: &str,
    settings: FieldTable,
) -> Result<Result<(), BoxError>, BoxError> {
    // An error closes the channel.
    let channel = link.own_channel().await?;
    match channel
        .queue_declare(short(name)?, DURABLE, settings)
        .await
        .map_err(Problem::from)
    {
        Ok(_) => Ok(Ok(())),
        Err(Problem::Channel(error)) => Ok(Err(error)),
        Err(problem) => Err(problem.into()),
    }
}

async fn check_exists(link: &Link, name: &str) -> Result<(), BoxError> {
    let options = QueueDeclareOptions {
        passive: true,
        ..DURABLE
    };
    let channel = link.own_channel().await?;
    channel
        .queue_declare(short(name)?, options, FieldTable::default())
        .await?;
    Ok(())
}

/// Receives the messages of one queue in RabbitMQ.
#[derive(Debug)]
pub struct RabbitSubscription {
    shared: Arc<Shared>,
    queue: String,
    setup: Setup,
    /// Only `None` after the end.
    open: Option<(Channel, Consumer)>,
}

impl RabbitSubscription {
    /// Closes the channel, and only then drops the consumer. A consumer that is dropped first is
    /// cancelled. Then the server hands the queue to the next consumer, and gives it later
    /// messages before the ones that are not finished here, which only go back to the queue when
    /// the channel is closed.
    fn end(&mut self) -> impl Future<Output = ()> + Send + 'static {
        // Never dropped if the program does not wait for the end. The connection ends with the
        // program, which also is a single step for the server.
        let open = self
            .open
            .take()
            .map(|(channel, consumer)| (channel, ManuallyDrop::new(consumer)));
        async move {
            if let Some((channel, consumer)) = open {
                let close = channel.close(REPLY_SUCCESS, "".into());
                if let Ok(Err(error)) = timeout(TIMEOUT, close).await {
                    debug!(%error, "cannot close a channel, it may be closed already");
                }
                drop(ManuallyDrop::into_inner(consumer));
            }
        }
    }
}

impl Drop for RabbitSubscription {
    fn drop(&mut self) {
        if self.open.is_some() {
            let end = self.end();
            if let Ok(runtime) = Handle::try_current() {
                runtime.spawn(end);
            }
        }
    }
}

impl Subscription for RabbitSubscription {
    type Delivery = RabbitDelivery;

    async fn next(&mut self) -> Option<RabbitDelivery> {
        let (_, consumer) = self.open.as_mut()?;
        match consumer.next().await? {
            Ok(delivery) => {
                let key = delivery
                    .properties
                    .headers()
                    .as_ref()
                    .and_then(|headers| headers.inner().get(KEY_HEADER)?.as_long_string())
                    .map(|key| String::from_utf8_lossy(key.as_bytes()).into_owned());
                Some(RabbitDelivery {
                    shared: self.shared.clone(),
                    queue: self.queue.clone(),
                    setup: self.setup,
                    key,
                    delivery,
                })
            }
            Err(error) => {
                debug!(queue = self.queue, %error, "cannot receive any more messages");
                None
            }
        }
    }

    async fn close(mut self) {
        self.end().await;
    }
}

/// A message from RabbitMQ.
#[derive(Debug)]
pub struct RabbitDelivery {
    shared: Arc<Shared>,
    queue: String,
    setup: Setup,
    key: Option<String>,
    delivery: lapin::message::Delivery,
}

impl Delivery for RabbitDelivery {
    fn body(&self) -> &[u8] {
        &self.delivery.data
    }

    fn key(&self) -> Option<&str> {
        self.key.as_deref()
    }

    async fn finish(self) -> Result<(), BoxError> {
        if self.delivery.acker.ack(BasicAckOptions::default()).await? {
            Ok(())
        } else {
            Err("the message was finished before".into())
        }
    }

    async fn put_aside(self, why: &Aside) -> Result<(), BoxError> {
        let target = format!("{}{}", self.queue, why.suffix());
        let properties = &self.delivery.properties;
        // Headers with these names were added by the server, or by an earlier round.
        let from_sender = |name: &str| !name.starts_with("x-") && !name.starts_with("MT-Fault");
        let mut headers = FieldTable::default();
        for (name, value) in properties.headers().iter().flatten() {
            if from_sender(name.as_str()) {
                headers.insert(name.clone(), value.clone());
            }
        }
        // The names that MassTransit uses, so that its tools can show them.
        let mut set = |name: &str, value: &str| {
            headers.insert(name.into(), AMQPValue::LongString(value.into()));
        };
        match why {
            Aside::Failed { error } => {
                set("MT-Reason", "fault");
                set("MT-Fault-Message", error);
                set("MT-Fault-InputAddress", &format!("queue:{}", self.queue));
                set("MT-Fault-Timestamp", &jiff::Timestamp::now().to_string());
            }
            Aside::Skipped => set("MT-Reason", "dead-letter"),
        }
        let properties = properties.clone().with_headers(headers);

        let link = &self.shared.sending;
        let channel = link.own_channel().await?;
        let body = &self.delivery.data;
        if publish(&channel, "", &target, body, properties.clone()).await? == Arrived::Nowhere {
            declare_aside(link, &target, self.setup).await?;
            if publish(&channel, "", &target, body, properties).await? == Arrived::Nowhere {
                warn!(
                    queue = target,
                    "cannot put a message aside, there is no such queue"
                );
                return Err(format!("there is no queue {target}").into());
            }
        }
        self.finish().await
    }
}
