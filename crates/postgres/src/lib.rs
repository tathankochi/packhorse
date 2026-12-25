//! PostgreSQL storage for [packhorse](https://docs.rs/packhorse): the outbox and the inbox, in
//! the same database as the data of the application.

use std::{str::FromStr, sync::Arc, time::Duration};

use packhorse_core::{Batch, Destination, Outcome, Parcel, Storage, Stored, Waiter};
use sqlx::{AssertSqlSafe, PgConnection, PgPool, Row, Transaction, postgres::PgListener};
use tokio::time::{sleep, timeout};
use tracing::{debug, warn};
use uuid::Uuid;

/// The most lanes that one batch takes, so that several relays can share the work.
const LANES_PER_BATCH: i64 = 8;

/// The version of the tables and functions in `schema.sql`.
const VERSION: i32 = 1;

/// The outbox and the inbox in a PostgreSQL database.
///
/// The tables are in a schema of their own, `packhorse`. Create them with
/// [`install`](Self::install), or put the text of [`schema_sql`](Self::schema_sql) into your own
/// migrations.
///
/// Each running relay keeps one connection of the pool to hear about new messages. Behind a
/// connection pooler that does not support `LISTEN`, it looks for messages once per second.
#[derive(Debug, Clone)]
pub struct PgStorage {
    pool: PgPool,
    sql: Arc<Sql>,
}

/// The name cannot be used for a schema.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct InvalidSchema(String);

impl std::error::Error for InvalidSchema {}

impl std::fmt::Display for InvalidSchema {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{:?} is not a schema name of a-z, 0-9 and _ with 1 to 40 characters",
            self.0
        )
    }
}

impl PgStorage {
    /// Uses the schema `packhorse`.
    pub fn new(pool: PgPool) -> Self {
        Self::with_schema(pool, "packhorse").expect("a valid name")
    }

    /// Uses another schema, for example because two applications share a database.
    ///
    /// The name may hold lower case letters, digits and `_`.
    pub fn with_schema(pool: PgPool, schema: &str) -> Result<Self, InvalidSchema> {
        let first = |c: char| c.is_ascii_lowercase() || c == '_';
        let valid = schema.len() <= 40
            && schema.starts_with(first)
            && schema.chars().all(|c| first(c) || c.is_ascii_digit());
        if !valid {
            return Err(InvalidSchema(schema.to_owned()));
        }
        Ok(Self {
            pool,
            sql: Arc::new(Sql::new(schema)),
        })
    }

    /// The SQL that creates the tables.
    pub fn schema_sql(&self) -> &str {
        &self.sql.schema
    }

    /// Creates the schema and the tables if they are missing. Several processes can do this at
    /// the same time.
    ///
    /// Fails if they were made by a version of this library that does not fit.
    pub async fn install(&self) -> Result<(), sqlx::Error> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(7017280452245743464)")
            .execute(&mut *tx)
            .await?;
        let installed: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{}.outbox", self.sql.name))
            .fetch_one(&mut *tx)
            .await?;
        if installed {
            let name = &self.sql.name;
            let version = format!("SELECT max(version) FROM {name}.version");
            let version: Option<i32> = sqlx::query_scalar(AssertSqlSafe(version))
                .fetch_one(&mut *tx)
                .await?;
            if version != Some(VERSION) {
                let version = version.map_or("no".into(), |version| version.to_string());
                return Err(sqlx::Error::Configuration(
                    format!(
                        "the tables in the schema {name} have version {version}, but this \
                         version of packhorse needs {VERSION}"
                    )
                    .into(),
                ));
            }
        } else {
            sqlx::raw_sql(AssertSqlSafe(self.sql.schema.clone()))
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await
    }

    /// The pool that was given to [`new`](Self::new).
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// The statements, with the name of the schema filled in. The longer ones are functions in
/// `schema.sql`.
#[derive(Debug)]
struct Sql {
    name: String,
    channel: String,
    schema: String,
    add: Arc<str>,
    claim: Arc<str>,
    settle: Arc<str>,
    first_time: Arc<str>,
    forget: Arc<str>,
}

impl Sql {
    fn new(name: &str) -> Self {
        let channel = format!("{name}_outbox");
        let schema = format!(
            "CREATE SCHEMA IF NOT EXISTS {name};\n\n{}",
            include_str!("schema.sql")
                .replace("packhorse_outbox", &channel)
                .replace("packhorse.", &format!("{name}."))
        );
        Self {
            add: format!("SELECT {name}.send($1, $2, $3, $4, $5)").into(),
            claim: format!(
                "SELECT seq, id, destination, key, content_type, body, failures
                FROM {name}.claim($1, $2, $3, $4)"
            )
            .into(),
            settle: format!("SELECT {name}.settle($1, $2, $3, $4, $5, $6, $7)").into(),
            first_time: format!(
                "INSERT INTO {name}.inbox (endpoint, id) VALUES ($1, $2) ON CONFLICT DO NOTHING"
            )
            .into(),
            forget: format!(
                "DELETE FROM {name}.inbox WHERE (endpoint, id) IN (
                    SELECT endpoint, id FROM {name}.inbox
                    WHERE handled_at < now() - $2 * interval '1 millisecond' AND endpoint = $1
                    LIMIT 5000
                    FOR UPDATE SKIP LOCKED)"
            )
            .into(),
            name: name.to_owned(),
            channel,
            schema,
        }
    }
}

fn millis(time: Duration) -> i64 {
    // About 300 years. More than that is too much for a time in PostgreSQL.
    time.as_millis().min(10_000_000_000_000) as i64
}

/// Text in PostgreSQL cannot hold this character.
fn without_nul(text: &str) -> String {
    text.replace('\0', "\u{fffd}")
}

impl Storage for PgStorage {
    type Connection = PgConnection;
    type Transaction = Transaction<'static, sqlx::Postgres>;
    type Waiter = PgWaiter;
    type Error = sqlx::Error;

    async fn begin(&self) -> Result<Self::Transaction, sqlx::Error> {
        self.pool.begin().await
    }

    async fn commit(tx: Self::Transaction) -> Result<(), sqlx::Error> {
        tx.commit().await
    }

    async fn add(&self, connection: &mut PgConnection, parcel: &Parcel) -> Result<(), sqlx::Error> {
        sqlx::query(AssertSqlSafe(self.sql.add.clone()))
            .bind(parcel.id)
            .bind(parcel.destination.to_string())
            .bind(&parcel.key)
            .bind(&parcel.content_type)
            .bind(&parcel.body)
            .execute(connection)
            .await?;
        Ok(())
    }

    async fn claim(&self, limit: u32, lease: Duration) -> Result<Option<Batch>, sqlx::Error> {
        let claim = Uuid::new_v4();
        let rows = sqlx::query(AssertSqlSafe(self.sql.claim.clone()))
            .bind(claim)
            .bind(i64::from(limit))
            .bind(LANES_PER_BATCH)
            .bind(millis(lease))
            .fetch_all(&self.pool)
            .await?;
        if rows.is_empty() {
            return Ok(None);
        }
        let messages = rows
            .into_iter()
            .map(|row| {
                let destination: &str = row.try_get("destination")?;
                Ok(Stored {
                    seq: row.try_get("seq")?,
                    failures: row.try_get::<i32, _>("failures")?.try_into().unwrap_or(0),
                    parcel: Parcel {
                        id: row.try_get("id")?,
                        destination: Destination::from_str(destination)
                            .map_err(|error| sqlx::Error::Decode(error.into()))?,
                        key: row.try_get("key")?,
                        content_type: row.try_get("content_type")?,
                        body: row.try_get("body")?,
                    },
                })
            })
            .collect::<Result<_, sqlx::Error>>()?;
        Ok(Some(Batch { claim, messages }))
    }

    async fn settle(&self, claim: Uuid, outcomes: &[(i64, Outcome)]) -> Result<(), sqlx::Error> {
        let mut sent = Vec::new();
        let (mut failed, mut pauses, mut errors) = (Vec::new(), Vec::new(), Vec::new());
        let (mut dead, mut dead_errors) = (Vec::new(), Vec::new());
        for (seq, outcome) in outcomes {
            match outcome {
                Outcome::Sent => sent.push(*seq),
                Outcome::Failed { retry_in, error } => {
                    failed.push(*seq);
                    pauses.push(millis(*retry_in));
                    errors.push(without_nul(error));
                }
                Outcome::Dead { error } => {
                    dead.push(*seq);
                    dead_errors.push(without_nul(error));
                }
            }
        }
        sqlx::query(AssertSqlSafe(self.sql.settle.clone()))
            .bind(claim)
            .bind(sent)
            .bind(failed)
            .bind(pauses)
            .bind(errors)
            .bind(dead)
            .bind(dead_errors)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    fn waiter(&self) -> PgWaiter {
        PgWaiter {
            storage: self.clone(),
            listener: None,
        }
    }

    async fn first_time(
        &self,
        connection: &mut PgConnection,
        endpoint: &str,
        message: Uuid,
    ) -> Result<bool, sqlx::Error> {
        let result = sqlx::query(AssertSqlSafe(self.sql.first_time.clone()))
            .bind(endpoint)
            .bind(message)
            .execute(connection)
            .await?;
        Ok(result.rows_affected() == 1)
    }

    async fn forget(&self, endpoint: &str, age: Duration) -> Result<u64, sqlx::Error> {
        let mut count = 0;
        loop {
            // In small steps, so that no transaction is open for long.
            let result = sqlx::query(AssertSqlSafe(self.sql.forget.clone()))
                .bind(endpoint)
                .bind(millis(age))
                .execute(&self.pool)
                .await?;
            count += result.rows_affected();
            if result.rows_affected() == 0 {
                return Ok(count);
            }
        }
    }
}

/// Waits for new messages with `LISTEN`.
#[derive(Debug)]
pub struct PgWaiter {
    storage: PgStorage,
    listener: Option<PgListener>,
}

impl PgWaiter {
    async fn listen(&self) -> Result<PgListener, sqlx::Error> {
        let mut listener = PgListener::connect_with(&self.storage.pool).await?;
        listener.listen(&self.storage.sql.channel).await?;
        Ok(listener)
    }
}

impl Waiter for PgWaiter {
    async fn wait(&mut self, at_most: Duration) {
        let Some(listener) = &mut self.listener else {
            match timeout(at_most, self.listen()).await {
                // Look at the outbox once more, because no one heard about the messages that
                // came before this.
                Ok(Ok(listener)) => self.listener = Some(listener),
                Ok(Err(error)) => {
                    warn!(%error, "cannot listen for new messages, will look for them instead");
                    sleep(at_most).await;
                }
                Err(_) => {}
            }
            return;
        };
        // `Ok(None)` stands for a new connection, during which a message may have come.
        if let Ok(Err(error)) = timeout(at_most, listener.try_recv()).await {
            debug!(%error, "lost the connection that listens for new messages");
            self.listener = None;
            return;
        }
        while listener.next_buffered().is_some() {}
    }
}
