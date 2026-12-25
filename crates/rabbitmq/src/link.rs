use std::{collections::HashSet, sync::Arc, time::Duration};

use lapin::{
    Channel, Connection, ConnectionProperties, ExchangeKind, options::*, types::FieldTable,
    uri::AMQPUri,
};
use packhorse_core::BoxError;
use tokio::{sync::Mutex, time::timeout};

use crate::{Problem, short};

pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);

/// A connection that is made again when it is lost, with a channel to send on.
#[derive(Debug)]
pub(crate) struct Link {
    uri: AMQPUri,
    name: &'static str,
    // Locked while connecting, so that everyone waits for the same connection.
    current: Mutex<Option<Open>>,
    /// Exchanges that were declared, so that this is done once and not for each message.
    exchanges: Mutex<HashSet<String>>,
}

#[derive(Debug, Clone)]
struct Open {
    connection: Arc<Connection>,
    channel: Channel,
}

impl Link {
    pub(crate) fn new(uri: AMQPUri, name: &'static str) -> Self {
        Self {
            uri,
            name,
            current: Default::default(),
            exchanges: Default::default(),
        }
    }

    pub(crate) fn fresh(&self) -> Self {
        Self::new(self.uri.clone(), self.name)
    }

    async fn open(&self) -> Result<Open, BoxError> {
        let mut current = self.current.lock().await;
        let connection = match &*current {
            Some(open) if open.connection.status().connected() => {
                if open.channel.status().connected() {
                    return Ok(open.clone());
                }
                open.connection.clone()
            }
            _ => {
                let properties =
                    ConnectionProperties::default().with_connection_name(self.name.into());
                let connect = Connection::connect_uri(self.uri.clone(), properties);
                let connection = timeout(TIMEOUT, connect)
                    .await
                    .map_err(|_| "no answer in time")??;
                // It may be another server, or one that was set up anew.
                self.exchanges.lock().await.clear();
                Arc::new(connection)
            }
        };
        let channel = confirming_channel(&connection).await?;
        let open = Open {
            connection,
            channel,
        };
        *current = Some(open.clone());
        Ok(open)
    }

    /// The channel that everyone shares.
    pub(crate) async fn channel(&self) -> Result<Channel, BoxError> {
        Ok(self.open().await?.channel)
    }

    /// A channel of one's own. An error on it does not disturb others. It is closed when it is
    /// dropped.
    pub(crate) async fn own_channel(&self) -> Result<Channel, BoxError> {
        confirming_channel(&self.open().await?.connection).await
    }

    /// Makes sure that the exchange for a type of message exists.
    pub(crate) async fn declare_topic(&self, topic: &str) -> Result<(), Problem> {
        let mut exchanges = self.exchanges.lock().await;
        if !exchanges.contains(topic) {
            let channel = self.own_channel().await.map_err(Problem::Lost)?;
            declare_fanout(&channel, topic).await?;
            exchanges.insert(topic.to_owned());
        }
        Ok(())
    }

    /// Declares the exchange anew before the next message.
    pub(crate) async fn forget_topic(&self, topic: &str) {
        self.exchanges.lock().await.remove(topic);
    }
}

/// A channel on which the server confirms messages.
async fn confirming_channel(connection: &Connection) -> Result<Channel, BoxError> {
    let open = async {
        let channel = connection.create_channel().await?;
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        Ok::<_, lapin::Error>(channel)
    };
    Ok(timeout(TIMEOUT, open)
        .await
        .map_err(|_| "no answer in time")??)
}

pub(crate) async fn declare_fanout(channel: &Channel, name: &str) -> Result<(), Problem> {
    let options = ExchangeDeclareOptions {
        durable: true,
        ..Default::default()
    };
    let kind = ExchangeKind::Fanout;
    channel
        .exchange_declare(short(name)?, kind, options, FieldTable::default())
        .await?;
    Ok(())
}
