//! Measures how fast messages go into and out of the outbox, without a broker.
//!
//! ```text
//! PACKHORSE_POSTGRES=postgres://postgres:postgres@localhost/postgres \
//! cargo run --release -p packhorse-postgres --example outbox_speed
//! ```

use std::time::{Duration, Instant};

use packhorse_core::{Destination, Outcome, Parcel, Storage};
use packhorse_postgres::PgStorage;
use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};
use tokio::task::JoinSet;
use uuid::Uuid;

const SCHEMA: &str = "outbox_speed";

type Result<T = (), E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

fn parcel(key: Option<String>) -> Parcel {
    Parcel {
        id: Uuid::now_v7(),
        destination: Destination::Topic("Speed:Test".into()),
        key,
        content_type: "application/json".into(),
        body: vec![b'x'; 500],
    }
}

async fn fresh(pool: &PgPool) -> Result<PgStorage> {
    let drop = format!("DROP SCHEMA IF EXISTS {SCHEMA} CASCADE");
    sqlx::raw_sql(AssertSqlSafe(drop)).execute(pool).await?;
    let storage = PgStorage::with_schema(pool.clone(), SCHEMA)?;
    storage.install().await?;
    // PostgreSQL makes its plans now, when there is nothing in the tables, as it does in practice.
    let mut tasks = JoinSet::new();
    for _ in 0..16 {
        let storage = storage.clone();
        tasks.spawn(async move {
            for _ in 0..10 {
                storage.claim(256, Duration::from_secs(30)).await?;
            }
            Result::<_>::Ok(())
        });
    }
    while let Some(result) = tasks.join_next().await {
        result??;
    }
    Ok(storage)
}

/// Fills the outbox without going through the function, which would take long.
async fn fill(pool: &PgPool, messages: i64, key: &str) -> Result {
    let sql = format!(
        "INSERT INTO {SCHEMA}.outbox (lane, id, destination, key, content_type, body)
         SELECT CASE WHEN k IS NULL THEN 64 + n % 32 ELSE hashtextextended(k, 0) & 63 END,
            gen_random_uuid(), 'topic:Speed:Test', k, 'application/json', repeat('x', 500)::bytea
         FROM (SELECT n, {key} AS k FROM generate_series(1, $1) n) s"
    );
    sqlx::query(AssertSqlSafe(sql))
        .bind(messages)
        .execute(pool)
        .await?;
    Ok(())
}

/// Takes and settles batches for some seconds.
async fn drain(storage: &PgStorage, relays: usize, seconds: u64) -> Result<(usize, Duration)> {
    let start = Instant::now();
    let mut tasks = JoinSet::new();
    for _ in 0..relays {
        let storage = storage.clone();
        tasks.spawn(async move {
            let (mut messages, mut slowest) = (0, Duration::ZERO);
            while start.elapsed() < Duration::from_secs(seconds) {
                let begin = Instant::now();
                let batch = storage.claim(256, Duration::from_secs(30)).await?;
                slowest = slowest.max(begin.elapsed());
                let Some(batch) = batch else { break };
                let sent: Vec<_> = batch
                    .messages
                    .iter()
                    .map(|message| (message.seq, Outcome::Sent))
                    .collect();
                storage.settle(batch.claim, &sent).await?;
                messages += sent.len();
            }
            Result::<_>::Ok((messages, slowest))
        });
    }
    let (mut messages, mut slowest) = (0, Duration::ZERO);
    while let Some(result) = tasks.join_next().await {
        let (count, time) = result??;
        messages += count;
        slowest = slowest.max(time);
    }
    Ok((
        (messages as f64 / start.elapsed().as_secs_f64()) as usize,
        slowest,
    ))
}

#[tokio::main]
async fn main() -> Result {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&std::env::var("PACKHORSE_POSTGRES")?)
        .await?;

    let storage = fresh(&pool).await?;
    for writers in [1, 16] {
        let start = Instant::now();
        let mut tasks = JoinSet::new();
        for writer in 0..writers {
            let storage = storage.clone();
            tasks.spawn(async move {
                let mut count = 0;
                while start.elapsed() < Duration::from_secs(3) {
                    let mut tx = storage.begin().await?;
                    storage
                        .add(&mut tx, &parcel(Some(format!("{writer}-{count}"))))
                        .await?;
                    PgStorage::commit(tx).await?;
                    count += 1;
                }
                Result::<_>::Ok(count)
            });
        }
        let mut count = 0;
        while let Some(result) = tasks.join_next().await {
            count += result??;
        }
        println!(
            "{writers:>2} writers, one message per transaction: {:>6} per second",
            count / 3
        );
    }

    let many = std::env::args().nth(1).map_or(Ok(300_000), |n| n.parse())?;
    for (name, key) in [
        ("large backlog, no keys", "NULL::text"),
        ("large backlog, 100,000 keys", "'k' || n % 100000"),
        ("large backlog, all with one key", "'k'"),
    ] {
        for relays in [1, 4] {
            let storage = fresh(&pool).await?;
            fill(&pool, many, key).await?;
            let (rate, slowest) = drain(&storage, relays, 4).await?;
            println!("{name}, {relays} relays: {rate:>6} per second, slowest claim {slowest:.1?}");
        }
    }
    // The worst case: the first message of a key waits for its next attempt, and everything
    // behind it has to be skipped to find the others.
    let storage = fresh(&pool).await?;
    fill(&pool, many, "'k'").await?;
    let sql = format!(
        "UPDATE {SCHEMA}.outbox SET due_at = now() + interval '1 day'
         WHERE seq = (SELECT min(seq) FROM {SCHEMA}.outbox)"
    );
    sqlx::query(AssertSqlSafe(sql)).execute(&pool).await?;
    fill(&pool, 100_000, "CASE WHEN n % 2 = 0 THEN 'x' || n END").await?;
    let (rate, slowest) = drain(&storage, 1, 4).await?;
    println!("others behind a blocked key: {rate:>6} per second, slowest claim {slowest:.1?}");
    sqlx::raw_sql(AssertSqlSafe(format!("DROP SCHEMA {SCHEMA} CASCADE")))
        .execute(&pool)
        .await?;
    Ok(())
}
