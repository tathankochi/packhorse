use std::{
    collections::{BTreeMap, BTreeSet, HashMap, VecDeque},
    sync::{Arc, Mutex, MutexGuard},
};

use tokio::sync::Notify;

use crate::{
    broker::{Aside, BoxError, Broker, Delivery, QueueSpec, SendError, Subscription},
    parcel::{Destination, Parcel},
};

/// A broker in memory. It behaves like RabbitMQ: a queue gets a copy of each message on the
/// topics it is bound to, and a message that was not finished is delivered again when the
/// connection ends.
///
/// Clones share the same content.
#[derive(Debug, Clone, Default)]
pub struct MemoryBroker {
    shared: Arc<Shared>,
}

#[derive(Debug, Default)]
struct Shared {
    data: Mutex<Data>,
    changed: Notify,
}

#[derive(Debug, Default)]
struct Data {
    down: bool,
    refused: BTreeSet<String>,
    bindings: HashMap<String, BTreeSet<String>>,
    queues: BTreeMap<String, Queue>,
    next_tag: u64,
    next_subscription: u64,
}

#[derive(Debug, Default)]
struct Queue {
    waiting: BTreeMap<u64, Parcel>,
    /// Messages that a subscription has, by tag. The tag is also the place in the queue.
    taken: BTreeMap<u64, (u64, Parcel)>,
    /// Open subscriptions, the active one first.
    subscriptions: VecDeque<u64>,
}

impl Data {
    fn put(&mut self, queue: &str, parcel: Parcel) {
        self.next_tag += 1;
        let tag = self.next_tag;
        self.queues
            .entry(queue.to_owned())
            .or_default()
            .waiting
            .insert(tag, parcel);
    }

    fn close(&mut self, queue: &str, subscription: u64) {
        let Some(queue) = self.queues.get_mut(queue) else {
            return;
        };
        queue.subscriptions.retain(|&open| open != subscription);
        for (tag, (owner, parcel)) in std::mem::take(&mut queue.taken) {
            if owner == subscription {
                queue.waiting.insert(tag, parcel);
            } else {
                queue.taken.insert(tag, (owner, parcel));
            }
        }
    }
}

impl MemoryBroker {
    /// A broker without queues.
    pub fn new() -> Self {
        Self::default()
    }

    fn data(&self) -> MutexGuard<'_, Data> {
        self.shared
            .data
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// The messages in a queue, also those that are being handled.
    pub fn messages(&self, queue: &str) -> Vec<Parcel> {
        self.data()
            .queues
            .get(queue)
            .map_or_else(Vec::new, |queue| {
                let taken = queue
                    .taken
                    .iter()
                    .map(|(tag, (_, parcel))| (*tag, parcel.clone()));
                let waiting = queue
                    .waiting
                    .iter()
                    .map(|(tag, parcel)| (*tag, parcel.clone()));
                taken
                    .chain(waiting)
                    .collect::<BTreeMap<_, _>>()
                    .into_values()
                    .collect()
            })
    }

    /// Whether an endpoint has made this queue.
    pub fn has_queue(&self, queue: &str) -> bool {
        self.data().queues.contains_key(queue)
    }

    /// Ends all connections and refuses new ones until [`start`](Self::start).
    pub fn stop(&self) {
        self.data().down = true;
        self.disconnect();
    }

    /// Accepts connections again.
    pub fn start(&self) {
        self.data().down = false;
        self.shared.changed.notify_waiters();
    }

    /// Ends all connections. New ones are possible at once.
    pub fn disconnect(&self) {
        let mut data = self.data();
        let open: Vec<_> = data
            .queues
            .iter()
            .flat_map(|(name, queue)| queue.subscriptions.iter().map(|id| (name.clone(), *id)))
            .collect();
        for (queue, subscription) in open {
            data.close(&queue, subscription);
        }
        drop(data);
        self.shared.changed.notify_waiters();
    }

    /// Refuses all messages to this topic or queue, for example `topic:Orders:Placed`.
    pub fn refuse(&self, destination: &str) {
        self.data().refused.insert(destination.to_owned());
    }

    /// Takes back [`refuse`](Self::refuse).
    pub fn accept(&self, destination: &str) {
        self.data().refused.remove(destination);
    }
}

impl Broker for MemoryBroker {
    type Subscription = MemorySubscription;

    async fn ready(&self) {
        loop {
            let changed = self.shared.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            if !self.data().down {
                return;
            }
            changed.await;
        }
    }

    async fn send(&self, parcel: &Parcel) -> Result<(), SendError> {
        let mut data = self.data();
        if data.down {
            return Err(SendError::Unavailable("the broker is down".into()));
        }
        if data.refused.contains(&parcel.destination.to_string()) {
            return Err(SendError::Refused("this destination is refused".into()));
        }
        match &parcel.destination {
            Destination::Queue(queue) => {
                if !data.queues.contains_key(queue) {
                    return Err(SendError::Refused(
                        format!("there is no queue {queue}").into(),
                    ));
                }
                data.put(queue, parcel.clone());
            }
            Destination::Topic(topic) => {
                for queue in data.bindings.get(topic).cloned().unwrap_or_default() {
                    data.put(&queue, parcel.clone());
                }
            }
        }
        drop(data);
        self.shared.changed.notify_waiters();
        Ok(())
    }

    async fn subscribe(&self, queue: &QueueSpec) -> Result<MemorySubscription, BoxError> {
        let mut data = self.data();
        if data.down {
            return Err("the broker is down".into());
        }
        for topic in &queue.topics {
            data.bindings
                .entry(topic.clone())
                .or_default()
                .insert(queue.name.clone());
        }
        data.next_subscription += 1;
        let id = data.next_subscription;
        data.queues
            .entry(queue.name.clone())
            .or_default()
            .subscriptions
            .push_back(id);
        Ok(MemorySubscription {
            broker: self.clone(),
            queue: queue.clone(),
            id,
        })
    }
}

/// Receives the messages of one queue of a [`MemoryBroker`].
#[derive(Debug)]
pub struct MemorySubscription {
    broker: MemoryBroker,
    queue: QueueSpec,
    id: u64,
}

impl Drop for MemorySubscription {
    fn drop(&mut self) {
        self.broker.data().close(&self.queue.name, self.id);
        self.broker.shared.changed.notify_waiters();
    }
}

impl Subscription for MemorySubscription {
    type Delivery = MemoryDelivery;

    async fn next(&mut self) -> Option<MemoryDelivery> {
        loop {
            let changed = self.broker.shared.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut data = self.broker.data();
                let queue = data.queues.get_mut(&self.queue.name)?;
                if !queue.subscriptions.contains(&self.id) {
                    return None;
                }
                let active =
                    !self.queue.single_active || queue.subscriptions.front() == Some(&self.id);
                let taken = queue
                    .taken
                    .values()
                    .filter(|(owner, _)| *owner == self.id)
                    .count();
                if active
                    && taken < self.queue.prefetch.into()
                    && let Some((tag, parcel)) = queue.waiting.pop_first()
                {
                    queue.taken.insert(tag, (self.id, parcel.clone()));
                    return Some(MemoryDelivery {
                        broker: self.broker.clone(),
                        queue: self.queue.name.clone(),
                        subscription: self.id,
                        tag,
                        parcel,
                    });
                }
            }
            changed.await;
        }
    }

    async fn close(self) {}
}

/// A message from a [`MemoryBroker`].
#[derive(Debug)]
pub struct MemoryDelivery {
    broker: MemoryBroker,
    queue: String,
    subscription: u64,
    tag: u64,
    parcel: Parcel,
}

impl MemoryDelivery {
    fn finish_and(self, aside: Option<&str>) -> Result<(), BoxError> {
        let mut data = self.broker.data();
        let owner = data
            .queues
            .get(&self.queue)
            .and_then(|queue| queue.taken.get(&self.tag))
            .map(|(owner, _)| *owner);
        if owner != Some(self.subscription) {
            return Err("the connection was lost".into());
        }
        if let Some(queue) = data.queues.get_mut(&self.queue) {
            queue.taken.remove(&self.tag);
        }
        if let Some(suffix) = aside {
            data.put(&format!("{}{suffix}", self.queue), self.parcel.clone());
        }
        drop(data);
        self.broker.shared.changed.notify_waiters();
        Ok(())
    }
}

impl Delivery for MemoryDelivery {
    fn body(&self) -> &[u8] {
        &self.parcel.body
    }

    fn key(&self) -> Option<&str> {
        self.parcel.key.as_deref()
    }

    async fn finish(self) -> Result<(), BoxError> {
        self.finish_and(None)
    }

    async fn put_aside(self, why: &Aside) -> Result<(), BoxError> {
        self.finish_and(Some(why.suffix()))
    }
}
