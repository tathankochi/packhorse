//! Measures how fast messages go the whole way: from the outbox through RabbitMQ to a handler
//! that inserts one row.
//!
//! ```text
//! cargo run --release -p packhorse --example speed
//! ```
//!
//! Uses the same servers as the example `orders`, and a schema of its own that it deletes.

use std::{
    env,
    time::{Duration, Instant},
};

use packhorse::{
    Broker, Context, Endpoint, Handler, HandlerResult, Message, Outbox, Outgoing, PgStorage,
    QueueSpec, RabbitMq, Relay, Subscription,
};
use serde::{Deserialize, Serialize};
use sqlx::{PgPool, postgres::PgPoolOptions};
use tokio::time::sleep;

const MESSAGES: i64 = 20_000;

#[derive(Serialize, Deserialize)]
struct Tick {
    number: i64,
}

impl Message for Tick {
    const NAME: &'static str = "Speed:Tick";
}

struct Insert;

impl Handler<Tick, PgStorage> for Insert {
    async fn handle(&self, tick: Tick, context: &mut Context<PgStorage>) -> HandlerResult {
        sqlx::query("INSERT INTO speed.tick (number) VALUES ($1)")
            .bind(tick.number)
            .execute(context.db())
            .await?;
        Ok(())
    }
}

/// Waits until the table has that many rows, and returns how long it took in seconds.
async fn wait_for(pool: &PgPool, count: &'static str, rows: i64) -> Result<f64, sqlx::Error> {
    let start = Instant::now();
    while sqlx::query_scalar::<_, i64>(count).fetch_one(pool).await? != rows {
        sleep(Duration::from_millis(20)).await;
    }
    Ok(start.elapsed().as_secs_f64())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let postgres = env::var("PACKHORSE_POSTGRES")
        .unwrap_or("postgres://postgres:postgres@localhost/postgres".into());
    let rabbitmq =
        env::var("PACKHORSE_RABBITMQ").unwrap_or("amqp://guest:guest@localhost:5672".into());
    let pool = PgPoolOptions::new()
        .max_connections(60)
        .connect(&postgres)
        .await?;
    let rabbit = RabbitMq::new(&rabbitmq)?;
    let storage = PgStorage::with_schema(pool.clone(), "speed")?;
    sqlx::raw_sql("DROP SCHEMA IF EXISTS speed CASCADE")
        .execute(&pool)
        .await?;
    storage.install().await?;
    sqlx::raw_sql("CREATE TABLE speed.tick (number bigint)")
        .execute(&pool)
        .await?;
    let outbox = Outbox::new(storage.clone());

    // Makes the queue, so that the messages have a place to go.
    rabbit
        .subscribe(&QueueSpec::new("speed"))
        .await?
        .close()
        .await;
    for (keys, messages) in [(MESSAGES, MESSAGES), (10, MESSAGES / 4), (1, MESSAGES / 20)] {
        let mut tx = pool.begin().await?;
        for number in 0..messages {
            let tick = Outgoing::send("speed", &Tick { number })?;
            let tick = tick.key(format!("key {}", number % keys));
            outbox.add(&mut tx, tick).await?;
            // Each key takes a lock until the commit, and PostgreSQL has a limit for these.
            if number % 1000 == 999 {
                tx.commit().await?;
                tx = pool.begin().await?;
            }
        }
        tx.commit().await?;

        let relay = Relay::new(storage.clone(), rabbit.clone()).spawn();
        let sent = wait_for(&pool, "SELECT count(*) FROM speed.outbox", 0).await?;
        relay.stop().await;

        let endpoint = Endpoint::new("speed", storage.clone(), rabbit.clone())
            .on::<Tick, _>(Insert)
            .concurrency(32)
            .spawn();
        let handled = wait_for(&pool, "SELECT count(*) FROM speed.tick", messages).await?;
        endpoint.stop().await;
        sqlx::raw_sql("TRUNCATE speed.tick").execute(&pool).await?;
        println!(
            "{keys:>6} keys: {:>6.0} sent and {:>6.0} handled per second",
            messages as f64 / sent,
            messages as f64 / handled,
        );
    }
    sqlx::raw_sql("DROP SCHEMA speed CASCADE")
        .execute(&pool)
        .await?;
    Ok(())
}
