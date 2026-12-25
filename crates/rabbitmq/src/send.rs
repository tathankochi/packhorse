use lapin::{
    BasicProperties, Channel, Confirmation,
    options::BasicPublishOptions,
    types::{AMQPValue, FieldTable},
};
use packhorse_core::{Destination, Parcel, SendError};
use tracing::debug;

use crate::{KEY_HEADER, Problem, link::Link, short};

/// Written to disk by the server.
const PERSISTENT: u8 = 2;

pub(crate) async fn send(link: &Link, parcel: &Parcel) -> Result<(), SendError> {
    let result = async {
        let channel = link.channel().await.map_err(Problem::Lost)?;
        match send_on(link, &channel, parcel).await {
            Err(Problem::Channel(error)) => {
                // The server closes a channel when it does not like one message, for example
                // because it is too large, and all others on their way fail with it. On a
                // channel of its own this message shows whether it was the one.
                debug!(%error, id = %parcel.id, "the channel was closed, trying a separate one");
                if let Destination::Topic(topic) = &parcel.destination {
                    link.forget_topic(topic).await;
                }
                let channel = link.own_channel().await.map_err(Problem::Lost)?;
                send_on(link, &channel, parcel).await
            }
            result => result,
        }
    };
    result.await.map_err(|problem| match problem {
        Problem::Lost(error) => SendError::Unavailable(error),
        Problem::Channel(error) | Problem::Refused(error) => SendError::Refused(error),
    })
}

async fn send_on(link: &Link, channel: &Channel, parcel: &Parcel) -> Result<(), Problem> {
    let mut headers = FieldTable::default();
    if let Some(key) = &parcel.key {
        headers.insert(
            KEY_HEADER.into(),
            AMQPValue::LongString(key.as_str().into()),
        );
    }
    let properties = BasicProperties::default()
        .with_delivery_mode(PERSISTENT)
        .with_content_type(short(&parcel.content_type)?)
        .with_message_id(short(&parcel.id.to_string())?)
        .with_headers(headers);
    match &parcel.destination {
        Destination::Topic(topic) => {
            link.declare_topic(topic).await?;
            // Fanout exchanges ignore the routing key. It is there for people who bind an
            // exchange of another kind to this one, to spread the messages by key.
            let key = parcel
                .key
                .as_deref()
                .and_then(|key| short(key).ok())
                .unwrap_or_default();
            if publish(channel, topic, key.as_str(), &parcel.body, properties).await?
                == Arrived::Nowhere
            {
                debug!(topic, id = %parcel.id, "no endpoint wants this message");
            }
            Ok(())
        }
        Destination::Queue(queue) => {
            match publish(channel, "", queue, &parcel.body, properties).await? {
                Arrived::Somewhere => Ok(()),
                Arrived::Nowhere => Err(Problem::Refused(
                    format!("there is no queue {queue}").into(),
                )),
            }
        }
    }
}

/// Whether a message arrived in at least one queue.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Arrived {
    Somewhere,
    Nowhere,
}

/// Publishes a message and waits until the server has stored it.
pub(crate) async fn publish(
    channel: &Channel,
    exchange: &str,
    routing_key: &str,
    body: &[u8],
    properties: BasicProperties,
) -> Result<Arrived, Problem> {
    let options = BasicPublishOptions {
        mandatory: true,
        ..Default::default()
    };
    let confirmation = channel
        .basic_publish(
            short(exchange)?,
            short(routing_key)?,
            options,
            body,
            properties,
        )
        .await?
        .await?;
    match confirmation {
        Confirmation::Ack(None) => Ok(Arrived::Somewhere),
        Confirmation::Ack(Some(_)) => Ok(Arrived::Nowhere),
        Confirmation::Nack(_) => Err(Problem::Refused(
            "the server did not store the message, the queue may be full".into(),
        )),
        Confirmation::NotRequested => unreachable!("confirmations are switched on"),
    }
}
