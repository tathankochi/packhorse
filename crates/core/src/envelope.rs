use std::{
    collections::BTreeMap,
    time::{Duration, SystemTime},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, value::RawValue};
use uuid::Uuid;

use crate::{
    message::{Message, check_name},
    parcel::{Destination, Parcel},
};

/// The media type of the envelope: the JSON envelope of MassTransit.
pub const CONTENT_TYPE: &str = "application/vnd.masstransit+json";

const URN: &str = "urn:message:";

/// The message could not be turned into JSON.
#[derive(Debug, thiserror::Error)]
#[error("cannot encode the message {name}: {source}")]
pub struct EncodeError {
    name: &'static str,
    source: serde_json::Error,
}

/// A message on its way out, with the information that travels with it.
///
/// Make one with [`publish`](Self::publish) or [`send`](Self::send), add what you need, and give
/// it to [`Outbox::add`](crate::Outbox::add) or [`Context::add`](crate::Context::add). For a
/// message without extras, `Outbox::publish` and `Context::publish` are shorter.
#[derive(Debug, Clone)]
pub struct Outgoing {
    id: Uuid,
    destination: Destination,
    key: Option<String>,
    name: &'static str,
    message: Box<RawValue>,
    correlation_id: Option<Uuid>,
    conversation_id: Option<Uuid>,
    initiator_id: Option<Uuid>,
    source: Option<String>,
    expires_in: Option<Duration>,
    headers: BTreeMap<String, Value>,
}

impl Outgoing {
    /// An event: every endpoint that handles this type of message gets a copy.
    pub fn publish<M: Message>(message: &M) -> Result<Self, EncodeError> {
        Self::new(message, Destination::Topic(M::NAME.to_owned()))
    }

    /// A command: only the endpoint with this name gets it.
    pub fn send<M: Message>(queue: &str, message: &M) -> Result<Self, EncodeError> {
        Self::new(message, Destination::Queue(queue.to_owned()))
    }

    fn new<M: Message>(message: &M, destination: Destination) -> Result<Self, EncodeError> {
        check_name::<M>();
        Ok(Self {
            id: Uuid::now_v7(),
            destination,
            key: None,
            name: M::NAME,
            message: serde_json::value::to_raw_value(message).map_err(|source| EncodeError {
                name: M::NAME,
                source,
            })?,
            correlation_id: None,
            conversation_id: None,
            initiator_id: None,
            source: None,
            expires_in: None,
            headers: BTreeMap::new(),
        })
    }

    /// Keeps this message in order with the other messages that have the same key, for example
    /// the id of the order that the messages are about.
    ///
    /// Transactions that store a message with the same key wait for each other.
    pub fn key(mut self, key: impl Into<String>) -> Self {
        self.key = Some(key.into());
        self
    }

    /// Uses this id instead of a new one. Receivers drop a second message with the same id.
    pub fn id(mut self, id: Uuid) -> Self {
        self.id = id;
        self
    }

    /// The id of the business process that this message is part of.
    pub fn correlation_id(mut self, id: Uuid) -> Self {
        self.correlation_id = Some(id);
        self
    }

    /// Adds a header. Headers are for information about the message, such as a tenant or a trace.
    pub fn header(mut self, name: impl Into<String>, value: impl Into<Value>) -> Self {
        self.headers.insert(name.into(), value.into());
        self
    }

    /// Receivers ignore the message when it arrives later than this.
    pub fn expires_in(mut self, time: Duration) -> Self {
        self.expires_in = Some(time);
        self
    }

    /// The id that receivers will see.
    pub fn message_id(&self) -> Uuid {
        self.id
    }

    /// Links this message to the one that caused it, unless that was set by hand.
    pub(crate) fn caused_by(mut self, cause: &Incoming, endpoint: &str) -> Self {
        self.conversation_id = self.conversation_id.or(cause.conversation_id);
        self.initiator_id = self
            .initiator_id
            .or(cause.correlation_id)
            .or(Some(cause.id));
        self.source = Some(format!("queue:{endpoint}"));
        self
    }

    /// Writes the envelope.
    pub fn into_parcel(self) -> Parcel {
        let now = SystemTime::now();
        let destination = self.destination.to_string();
        let envelope = Envelope {
            message_id: Some(self.id),
            correlation_id: self.correlation_id,
            conversation_id: Some(self.conversation_id.unwrap_or(self.id)),
            initiator_id: self.initiator_id,
            source_address: self.source,
            destination_address: Some(destination),
            message_type: vec![format!("{URN}{}", self.name)],
            message: self.message,
            expiration_time: self
                .expires_in
                .and_then(|time| to_text(now.checked_add(time)?)),
            sent_time: to_text(now),
            headers: Some(self.headers),
        };
        Parcel {
            id: self.id,
            destination: self.destination,
            key: self.key,
            content_type: CONTENT_TYPE.to_owned(),
            body: serde_json::to_vec(&envelope).expect("an envelope of strings and JSON is JSON"),
        }
    }
}

fn to_text(time: SystemTime) -> Option<String> {
    jiff::Timestamp::try_from(time)
        .ok()
        .map(|time| time.to_string())
}

/// Times in an envelope are for information. One that cannot be read is no reason to refuse the
/// message.
fn from_text(text: Option<String>) -> Option<jiff::Timestamp> {
    text?.parse().ok()
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Envelope {
    #[serde(default)]
    message_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    correlation_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    conversation_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    initiator_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    source_address: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    destination_address: Option<String>,
    #[serde(default)]
    message_type: Vec<String>,
    message: Box<RawValue>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    expiration_time: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    sent_time: Option<String>,
    #[serde(default)]
    headers: Option<BTreeMap<String, Value>>,
}

/// Why a received message could not be read.
#[derive(Debug, thiserror::Error)]
pub enum DecodeError {
    /// The bytes are not a JSON envelope.
    #[error("not a message envelope: {0}")]
    Envelope(#[source] serde_json::Error),
    /// Without an id a copy could not be told from a new message.
    #[error("the message has no id")]
    NoId,
}

/// What is known about a received message, apart from its content.
#[derive(Debug, Clone)]
pub struct Incoming {
    id: Uuid,
    correlation_id: Option<Uuid>,
    conversation_id: Option<Uuid>,
    initiator_id: Option<Uuid>,
    source: Option<String>,
    types: Vec<String>,
    message: Box<RawValue>,
    expires_at: Option<jiff::Timestamp>,
    sent_at: Option<jiff::Timestamp>,
    headers: BTreeMap<String, Value>,
}

impl Incoming {
    /// Reads an envelope.
    pub fn from_slice(body: &[u8]) -> Result<Self, DecodeError> {
        let envelope: Envelope = serde_json::from_slice(body).map_err(DecodeError::Envelope)?;
        Ok(Self {
            id: envelope.message_id.ok_or(DecodeError::NoId)?,
            correlation_id: envelope.correlation_id,
            conversation_id: envelope.conversation_id,
            initiator_id: envelope.initiator_id,
            source: envelope.source_address,
            types: envelope
                .message_type
                .into_iter()
                .map(|urn| urn.strip_prefix(URN).map(str::to_owned).unwrap_or(urn))
                .collect(),
            message: envelope.message,
            expires_at: from_text(envelope.expiration_time),
            sent_at: from_text(envelope.sent_time),
            headers: envelope.headers.unwrap_or_default(),
        })
    }

    /// The id of the message. A copy of the same message has the same id.
    pub fn id(&self) -> Uuid {
        self.id
    }

    /// The id of the business process that this message is part of.
    pub fn correlation_id(&self) -> Option<Uuid> {
        self.correlation_id
    }

    /// The id that this message shares with all messages that followed from the same first one.
    pub fn conversation_id(&self) -> Option<Uuid> {
        self.conversation_id
    }

    /// The id of the message or process that caused this one.
    pub fn initiator_id(&self) -> Option<Uuid> {
        self.initiator_id
    }

    /// The address of the endpoint that sent the message.
    pub fn source(&self) -> Option<&str> {
        self.source.as_deref()
    }

    /// The names of the message, the most exact one first. A message from .NET can have several,
    /// because it also carries its base types and interfaces.
    pub fn names(&self) -> &[String] {
        &self.types
    }

    /// A header, if the sender set it.
    pub fn header(&self, name: &str) -> Option<&Value> {
        self.headers.get(name)
    }

    /// All headers.
    pub fn headers(&self) -> &BTreeMap<String, Value> {
        &self.headers
    }

    /// When the message was sent, by the clock of the sender.
    pub fn sent_at(&self) -> Option<SystemTime> {
        self.sent_at.and_then(|time| time.try_into().ok())
    }

    /// Whether the time that the sender set with an expiry has passed.
    pub fn is_expired(&self) -> bool {
        self.expires_at
            .is_some_and(|at| at <= jiff::Timestamp::now())
    }

    /// Reads the content.
    pub fn decode<M: Message>(&self) -> Result<M, serde_json::Error> {
        serde_json::from_str(self.message.get())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct OrderPlaced {
        order_id: u64,
        note: String,
    }

    impl Message for OrderPlaced {
        const NAME: &'static str = "Contracts.Orders:OrderPlaced";
    }

    fn order() -> OrderPlaced {
        OrderPlaced {
            order_id: 9_007_199_254_740_993,
            note: "a \"quoted\" box 📦\n".into(),
        }
    }

    #[test]
    fn round_trip() {
        let correlation = Uuid::new_v4();
        let outgoing = Outgoing::publish(&order())
            .unwrap()
            .key("order-1")
            .correlation_id(correlation)
            .header("tenant", "acme")
            .expires_in(Duration::from_secs(60));
        let id = outgoing.message_id();
        let parcel = outgoing.into_parcel();
        assert_eq!(parcel.id, id);
        assert_eq!(parcel.key.as_deref(), Some("order-1"));
        assert_eq!(
            parcel.destination.to_string(),
            "topic:Contracts.Orders:OrderPlaced"
        );

        let incoming = Incoming::from_slice(&parcel.body).unwrap();
        assert_eq!(incoming.id(), id);
        assert_eq!(incoming.correlation_id(), Some(correlation));
        assert_eq!(incoming.conversation_id(), Some(id));
        assert_eq!(incoming.names(), ["Contracts.Orders:OrderPlaced"]);
        assert_eq!(incoming.header("tenant"), Some(&Value::from("acme")));
        assert!(incoming.sent_at().unwrap().elapsed().unwrap() < Duration::from_secs(60));
        assert!(!incoming.is_expired());
        assert_eq!(incoming.decode::<OrderPlaced>().unwrap(), order());
    }

    #[test]
    fn an_answer_belongs_to_the_same_conversation() {
        let first = Outgoing::publish(&order()).unwrap().into_parcel();
        let first = Incoming::from_slice(&first.body).unwrap();
        let second = Outgoing::send("billing", &order())
            .unwrap()
            .caused_by(&first, "orders")
            .into_parcel();
        let second = Incoming::from_slice(&second.body).unwrap();
        assert_ne!(second.id(), first.id());
        assert_eq!(second.conversation_id(), Some(first.id()));
        assert_eq!(second.initiator_id(), Some(first.id()));
        assert_eq!(second.source(), Some("queue:orders"));
    }

    #[test]
    fn reads_what_masstransit_writes() {
        let body = br#"{
          "messageId": "181c0000-6393-3630-36a4-08daf4e7c6da",
          "requestId": null,
          "correlationId": null,
          "conversationId": "181c0000-6393-3630-69c5-08daf4e7c6da",
          "initiatorId": null,
          "sourceAddress": "rabbitmq://localhost/HOST_bus_abc?temporary=true",
          "destinationAddress": "rabbitmq://localhost/Contracts.Orders:OrderPlaced",
          "responseAddress": null,
          "faultAddress": null,
          "messageType": ["urn:message:Contracts.Orders:OrderPlaced", "urn:message:Contracts:IEvent"],
          "message": {"orderId": 7, "note": "x", "somethingNew": [1, 2]},
          "expirationTime": null,
          "sentTime": "2023-01-12T21:27:46.0393405Z",
          "headers": {"MT-Activity-Id": "00-1-2-01"},
          "host": {"machineName": "H", "processId": 1, "massTransitVersion": "8.0.0.0"}
        }"#;
        let incoming = Incoming::from_slice(body).unwrap();
        assert_eq!(
            incoming.names(),
            ["Contracts.Orders:OrderPlaced", "Contracts:IEvent"]
        );
        assert_eq!(
            incoming.decode::<OrderPlaced>().unwrap(),
            OrderPlaced {
                order_id: 7,
                note: "x".into()
            }
        );
        assert_eq!(incoming.correlation_id(), None);
        assert!(incoming.sent_at().is_some());
    }

    #[test]
    fn a_strange_time_is_ignored() {
        let body = format!(
            r#"{{"messageId":"{}","message":{{}},"sentTime":"yesterday"}}"#,
            Uuid::nil()
        );
        assert_eq!(
            Incoming::from_slice(body.as_bytes()).unwrap().sent_at(),
            None
        );
    }

    #[test]
    fn refuses_what_it_cannot_use() {
        assert!(matches!(
            Incoming::from_slice(b"hello"),
            Err(DecodeError::Envelope(_))
        ));
        assert!(matches!(
            Incoming::from_slice(b"{}"),
            Err(DecodeError::Envelope(_))
        ));
        assert!(matches!(
            Incoming::from_slice(br#"{"message":{}}"#),
            Err(DecodeError::NoId)
        ));
    }

    #[test]
    fn an_old_message_expires() {
        let parcel = Outgoing::publish(&order())
            .unwrap()
            .expires_in(Duration::ZERO)
            .into_parcel();
        assert!(Incoming::from_slice(&parcel.body).unwrap().is_expired());
    }
}
