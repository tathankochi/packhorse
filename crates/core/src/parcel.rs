use std::{fmt, str::FromStr};

use uuid::Uuid;

/// Where a message goes.
///
/// The text form is `topic:NAME` or `queue:NAME`, the same short addresses that MassTransit
/// uses.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Destination {
    /// Every endpoint that handles this type of message gets a copy.
    Topic(String),
    /// One endpoint, by the name of its queue.
    Queue(String),
}

impl fmt::Display for Destination {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Topic(name) => write!(f, "topic:{name}"),
            Self::Queue(name) => write!(f, "queue:{name}"),
        }
    }
}

/// The text is not a [`Destination`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("not a destination: {0:?}, expected topic:NAME or queue:NAME")]
pub struct InvalidDestination(String);

impl FromStr for Destination {
    type Err = InvalidDestination;

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text.split_once(':') {
            Some(("topic", name)) if !name.is_empty() => Ok(Self::Topic(name.to_owned())),
            Some(("queue", name)) if !name.is_empty() => Ok(Self::Queue(name.to_owned())),
            _ => Err(InvalidDestination(text.to_owned())),
        }
    }
}

/// A message in its final form: the bytes that go over the wire and where they go.
///
/// This is what the outbox stores and what a [`Broker`](crate::Broker) sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Parcel {
    /// The id of the message. It stays the same however often the message is sent, and it is
    /// what the receiver uses to recognise a copy.
    pub id: Uuid,
    /// Where the message goes.
    pub destination: Destination,
    /// Messages with the same key are sent in the order in which they were stored.
    pub key: Option<String>,
    /// The media type of [`body`](Self::body).
    pub content_type: String,
    /// The encoded message.
    pub body: Vec<u8>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn destination_as_text() {
        for (text, destination) in [
            ("topic:A.B:C", Destination::Topic("A.B:C".into())),
            ("queue:billing", Destination::Queue("billing".into())),
        ] {
            assert_eq!(destination.to_string(), text);
            assert_eq!(text.parse(), Ok(destination));
        }
        for bad in ["", "topic", "topic:", "queue:", "exchange:a"] {
            assert!(bad.parse::<Destination>().is_err(), "{bad}");
        }
    }
}
