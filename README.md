# packhorse

[![CI](https://github.com/tathankochi/packhorse/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/tathankochi/packhorse/actions/workflows/ci.yml)
[![crates.io](https://img.shields.io/crates/v/packhorse)](https://crates.io/crates/packhorse)
[![Documentation](https://img.shields.io/docsrs/packhorse)](https://docs.rs/packhorse)
[![Licence: MIT or Apache-2.0](https://img.shields.io/badge/licence-MIT%20or%20Apache--2.0-blue)](#licence)
[![Rust 1.94 or later](https://img.shields.io/badge/rust-1.94%2B-orange)](#versions)

Reliable messages between services, for Rust.

A service changes its database and tells other services about it. These are two systems, and a
program can die between the two steps. Then the order is stored but no one hears about it, or
everyone hears about an order that was never stored. packhorse closes this gap on both sides:

- **Outbox:** the message is stored in PostgreSQL in the same transaction as your data. It is
  sent if the transaction is committed, and never if it is not.
- **Inbox:** the receiver notes each message in the same transaction as its own work. When a
  message arrives twice, the work is still done once.
- **Order:** messages with the same key are sent, and if you want also handled, in the order in
  which they were stored.
- **Failures:** retries with growing pauses, then an error queue. Hours without a broker or a
  database don't use up the attempts of a message.
- **.NET:** messages and queues follow the format of [MassTransit](https://masstransit.io) 8, so
  that Rust services can work next to .NET ones, and take over from them one at a time.

**Status:** new. The guarantees are tested in the ways described [below](#how-it-is-tested), but
no one has run it in production yet, and the API can still change.

## Example

```rust,no_run
use packhorse::{Context, Endpoint, Handler, HandlerResult, Message, Outbox, PgStorage, RabbitMq, Relay};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderPlaced {
    order_id: i64,
    customer: String,
}

impl Message for OrderPlaced {
    const NAME: &'static str = "Shop.Contracts:OrderPlaced";
}

struct SendInvoice;

impl Handler<OrderPlaced, PgStorage> for SendInvoice {
    async fn handle(&self, order: OrderPlaced, context: &mut Context<PgStorage>) -> HandlerResult {
        // Part of the same transaction as the note that this message was handled.
        sqlx::query("INSERT INTO invoice (order_id, customer) VALUES ($1, $2)")
            .bind(order.order_id)
            .bind(order.customer)
            .execute(context.db())
            .await?;
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let pool = sqlx::PgPool::connect("postgres://postgres:postgres@localhost/shop").await?;
    let storage = PgStorage::new(pool.clone());
    storage.install().await?;
    let rabbit = RabbitMq::new("amqp://guest:guest@localhost:5672")?;

    // The receiving side. Usually this is another service with another database.
    let endpoint = Endpoint::new("invoices", storage.clone(), rabbit.clone())
        .on::<OrderPlaced, _>(SendInvoice)
        .spawn();

    // The sending side: the relay takes messages from the outbox to RabbitMQ.
    let relay = Relay::new(storage.clone(), rabbit).spawn();
    let outbox = Outbox::new(storage);

    let mut tx = pool.begin().await?;
    let order_id: i64 = sqlx::query_scalar("INSERT INTO orders (customer) VALUES ($1) RETURNING id")
        .bind("Ada")
        .fetch_one(&mut *tx)
        .await?;
    outbox.publish(&mut tx, &OrderPlaced { order_id, customer: "Ada".into() }).await?;
    tx.commit().await?;

    tokio::signal::ctrl_c().await?;
    relay.stop().await;
    endpoint.stop().await;
    Ok(())
}
```

`cargo run -p packhorse --example orders` runs a version of this that creates its own tables.

To use it:

```toml
[dependencies]
packhorse = "0.1"
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["postgres", "runtime-tokio"] }
tokio = { version = "1", features = ["full"] }
```

## Read on

- [Documentation of the API](https://docs.rs/packhorse).
- [What is guaranteed and what is not](https://github.com/tathankochi/packhorse/blob/main/docs/guarantees.md). Read this before you use it.
- [Running it](https://github.com/tathankochi/packhorse/blob/main/docs/operation.md): settings, what to watch, messages that failed, limits.
- [Working with MassTransit](https://github.com/tathankochi/packhorse/blob/main/docs/masstransit.md): names, queues, moving a service to Rust.

## Versions

| | Works with | Tested for each change |
| --- | --- | --- |
| Rust | 1.94 or later | 1.94 and the latest one |
| PostgreSQL | 15 or later | 15, 16, 17, 18 |
| RabbitMQ | 4.0 or later | 4.0, 4.1, 4.2 and the latest one |
| MassTransit | 8 | 8.5 |

The crates `packhorse`, `packhorse-core`, `packhorse-postgres` and `packhorse-rabbitmq` belong
together and always have the same version. Until 1.0, a new minor version, such as 0.2 after 0.1, may
change the API, the tables, or the oldest version of Rust. A patch, such as 0.1.1, does not. The
[changelog](https://github.com/tathankochi/packhorse/blob/main/CHANGELOG.md) says what changed and
how to update.

## How it is tested

- **Simulation.** Relays, endpoints and handlers run in simulated time while programs die at any
  moment, answers get lost, calls hang, the broker goes away and handlers panic. After each run
  every message must have had its effect exactly once and in order. `cargo test` does 400 different
  runs in a few seconds, and a failed one can be repeated by its number.
- **Crash test.** Real programs on a real PostgreSQL and a real RabbitMQ are killed, and their
  connections cut, at random moments: `cargo run --release -p packhorse-crashtest -- 30`.
- **Contract.** Every storage has to pass the same checks, the one in memory that the simulation
  uses as well as PostgreSQL.
- **MassTransit.** Events and commands go in both directions between a Rust endpoint and the real
  MassTransit.
- **The tests themselves.** For each promise, the code was broken on purpose to see that a test
  notices.

## Other projects

If packhorse is not what you need, maybe one of these is:
[hexeract](https://github.com/nubster-opensources/hexeract) (mediator, bus, outbox and
scheduler, also for MySQL and SQLite),
[outlast](https://github.com/chrysaor/outlast) (outbox, inbox, deadlines and sagas on
PostgreSQL alone),
[ruststream](https://github.com/powersemmi/ruststream) (handlers for several brokers) and
[apalis](https://github.com/apalis-dev/apalis) (background jobs).

## Licence

Either of [Apache License, Version 2.0](https://github.com/tathankochi/packhorse/blob/main/LICENSE-APACHE) or [MIT license](https://github.com/tathankochi/packhorse/blob/main/LICENSE-MIT), as you
like. Unless you say otherwise, what you contribute is licensed the same way.
