//! Needs a PostgreSQL server. Set `PACKHORSE_POSTGRES` to its address, for example
//! `postgres://postgres:postgres@localhost/postgres`. Each test uses a schema of its own.

use std::{
    sync::atomic::{AtomicU32, Ordering},
    time::{Duration, Instant},
};

use packhorse_core::{Destination, Outcome, Parcel, Storage, testing::check_storage};
use packhorse_postgres::PgStorage;
use sqlx::{AssertSqlSafe, PgPool, postgres::PgPoolOptions};
use uuid::Uuid;

async fn pool() -> PgPool {
    let url = std::env::var("PACKHORSE_POSTGRES").expect("PACKHORSE_POSTGRES is not set");
    PgPoolOptions::new()
        .max_connections(20)
        .connect(&url)
        .await
        .unwrap()
}

async fn fresh(pool: &PgPool) -> PgStorage {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let schema = format!(
        "test_{}_{}",
        std::process::id(),
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE"
    )))
    .execute(pool)
    .await
    .unwrap();
    let storage = PgStorage::with_schema(pool.clone(), &schema).unwrap();
    storage.install().await.unwrap();
    storage
}

#[tokio::test(flavor = "multi_thread")]
async fn keeps_its_promises() {
    let pool = pool().await;
    check_storage(|| fresh(&pool)).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn can_be_installed_by_many_at_once() {
    let pool = pool().await;
    let schema = format!("test_{}_install", std::process::id());
    let storage = PgStorage::with_schema(pool.clone(), &schema).unwrap();
    let mut tasks = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let storage = storage.clone();
        tasks.spawn(async move { storage.install().await.unwrap() });
    }
    tasks.join_all().await;
    storage.install().await.unwrap();

    // Made by a later version of this library.
    let sql = format!("UPDATE {schema}.version SET version = 1000");
    sqlx::query(AssertSqlSafe(sql))
        .execute(&pool)
        .await
        .unwrap();
    let error = storage.install().await.unwrap_err();
    assert!(error.to_string().contains("have version 1000"), "{error}");
}

#[tokio::test]
async fn a_dead_message_can_be_looked_at() {
    let pool = pool().await;
    let storage = fresh(&pool).await;
    let parcel = Parcel {
        id: Uuid::now_v7(),
        destination: Destination::Queue("q".into()),
        key: Some("k".into()),
        content_type: "text/plain".into(),
        body: b"hello".to_vec(),
    };
    let mut tx = storage.begin().await.unwrap();
    storage.add(&mut tx, &parcel).await.unwrap();
    PgStorage::commit(tx).await.unwrap();
    let batch = storage
        .claim(1, Duration::from_secs(9))
        .await
        .unwrap()
        .unwrap();
    let outcome = Outcome::Dead {
        error: "no \0 such queue".into(),
    };
    storage
        .settle(batch.claim, &[(batch.messages[0].seq, outcome)])
        .await
        .unwrap();

    let schema = storage.schema_sql().lines().next().unwrap();
    let schema = schema
        .trim_start_matches("CREATE SCHEMA IF NOT EXISTS ")
        .trim_end_matches(';');
    let row: (Uuid, String, i32, String) = sqlx::query_as(AssertSqlSafe(format!(
        "SELECT id, convert_from(body, 'UTF8'), failures, error FROM {schema}.dead"
    )))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        row,
        (
            parcel.id,
            "hello".into(),
            1,
            "no \u{fffd} such queue".into()
        )
    );
}

/// Some versions of PostgreSQL once took 300 ms for each of these, see `schema.sql`.
#[tokio::test]
async fn takes_little_time_for_a_few_messages() {
    let pool = pool().await;
    let storage = fresh(&pool).await;
    let mut times = Vec::new();
    for number in 0..21 {
        let parcel = Parcel {
            id: Uuid::now_v7(),
            destination: Destination::Queue("q".into()),
            key: Some(format!("k{number}")),
            content_type: "text/plain".into(),
            body: Vec::new(),
        };
        let mut tx = storage.begin().await.unwrap();
        storage.add(&mut tx, &parcel).await.unwrap();
        PgStorage::commit(tx).await.unwrap();
        let start = Instant::now();
        let batch = storage.claim(256, Duration::from_secs(9)).await.unwrap();
        let batch = batch.unwrap();
        let sent = [(batch.messages[0].seq, Outcome::Sent)];
        storage.settle(batch.claim, &sent).await.unwrap();
        times.push(start.elapsed());
    }
    times.sort();
    // Usually about 1 ms, with room for a slow computer that runs other tests as well.
    assert!(times[10] < Duration::from_millis(100), "{times:?}");
}

#[tokio::test]
async fn refuses_a_dangerous_schema_name() {
    let pool = PgPoolOptions::new()
        .connect_lazy("postgres://localhost/x")
        .unwrap();
    for name in [
        "",
        "a b",
        "a;drop",
        "A",
        "1a",
        "a\"",
        "a.b",
        &"a".repeat(41),
    ] {
        assert!(
            PgStorage::with_schema(pool.clone(), name).is_err(),
            "{name}"
        );
    }
    assert!(PgStorage::with_schema(pool, "shop_2").is_ok());
}
