use std::sync::Arc;

use futures_util::StreamExt;
use lapin::{
    Consumer,
    options::*,
    types::{AMQPValue, FieldTable},
};
use packhorse_core::{Aside, BoxError, Delivery, QueueSpec, Subscription};
use tracing::{debug, warn};

use crate::{
    KEY_HEADER, Problem, Shared,
    link::{Link, declare_fanout},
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
    declare_queue(link, &error_queue, quorum(), false).await?;
    let mut settings = quorum();
    let mut set = |name: &str, value| {
        settings.insert(name.into(), value);
    };
    // Without a place to go, a message that is over the limit would be thrown away.
    set(
        "x-delivery-limit",
        AMQPValue::LongLongInt(shared.delivery_limit.into()),
    );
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
    declare_queue(link, &queue.name, settings, queue.single_active).await?;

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
        consumer,
    })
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

/// Creates a queue. If there is one with other settings, for example made by MassTransit, it is
/// used as it is, unless the settings are `required`.
async fn declare_queue(
    link: &Link,
    name: &str,
    settings: FieldTable,
    required: bool,
) -> Result<(), BoxError> {
    let options = QueueDeclareOptions {
        durable: true,
        ..Default::default()
    };
    let channel = link.own_channel().await?;
    let Err(error) = channel.queue_declare(short(name)?, options, settings).await else {
        return Ok(());
    };
    let error = Problem::from(error);
    if !matches!(error, Problem::Channel(_)) {
        return Err(error.into());
    }
    if required {
        let error = BoxError::from(error);
        return Err(format!(
            "the queue {name} exists with other settings, but an endpoint that works in order \
             needs a queue with its own settings, delete the queue or use another name: {error}"
        )
        .into());
    }
    let channel = link.own_channel().await?;
    let options = QueueDeclareOptions {
        passive: true,
        ..options
    };
    channel
        .queue_declare(short(name)?, options, FieldTable::default())
        .await?;
    let error = BoxError::from(error);
    debug!(queue = name, %error, "the queue exists with other settings, it is used as it is");
    Ok(())
}

/// Receives the messages of one queue in RabbitMQ.
#[derive(Debug)]
pub struct RabbitSubscription {
    shared: Arc<Shared>,
    queue: String,
    // Closes its channel when it is dropped. The messages that were not finished go back to the
    // queue then.
    consumer: Consumer,
}

impl Subscription for RabbitSubscription {
    type Delivery = RabbitDelivery;

    async fn next(&mut self) -> Option<RabbitDelivery> {
        match self.consumer.next().await? {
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
}

/// A message from RabbitMQ.
#[derive(Debug)]
pub struct RabbitDelivery {
    shared: Arc<Shared>,
    queue: String,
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
            declare_queue(link, &target, quorum(), false).await?;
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
