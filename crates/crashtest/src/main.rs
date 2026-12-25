//! A small system of real programs on a real PostgreSQL and a real RabbitMQ, while programs are
//! killed and connections are cut at random moments. In the end every order must have been
//! billed exactly once and in order, and every bill audited exactly once.
//!
//! ```text
//! PACKHORSE_POSTGRES=postgres://postgres:postgres@localhost/postgres \
//! PACKHORSE_RABBITMQ=amqp://guest:guest@localhost:5672 \
//! cargo run --release -p packhorse-crashtest -- 30
//! ```
//!
//! The number is for how many seconds to do harm. Only one of these can run at a time.

use std::{
    collections::{BTreeMap, BTreeSet},
    env,
    fs::File,
    io::Write,
    process::Stdio,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use packhorse::{
    Backoff, Context, Endpoint, Handler, HandlerResult, Message, Outbox, Outgoing, PgStorage,
    RabbitMq, Relay,
};
use serde::{Deserialize, Serialize};
use sqlx::{
    AssertSqlSafe, PgPool,
    postgres::{PgConnectOptions, PgPoolOptions},
};
use tokio::{
    io::{AsyncBufReadExt, BufReader, copy_bidirectional},
    net::{TcpListener, TcpStream},
    process::{Child, Command},
    sync::watch,
    task::JoinSet,
    time::{Instant, sleep},
};

type Result<T = (), E = Box<dyn std::error::Error + Send + Sync>> = std::result::Result<T, E>;

#[derive(Serialize, Deserialize)]
struct OrderPlaced {
    account: String,
    number: i64,
}

impl Message for OrderPlaced {
    const NAME: &'static str = "CrashTest:OrderPlaced";
}

#[derive(Serialize, Deserialize)]
struct OrderBilled {
    account: String,
    number: i64,
}

impl Message for OrderBilled {
    const NAME: &'static str = "CrashTest:OrderBilled";
}

struct Billing;

impl Handler<OrderPlaced, PgStorage> for Billing {
    async fn handle(&self, order: OrderPlaced, context: &mut Context<PgStorage>) -> HandlerResult {
        let OrderPlaced { account, number } = order;
        sqlx::query("INSERT INTO bill (account, number) VALUES ($1, $2)")
            .bind(&account)
            .bind(number)
            .execute(context.db())
            .await?;
        // Gives the killer something to interrupt.
        sleep(Duration::from_millis(fastrand::u64(0..4))).await;
        let event = Outgoing::publish(&OrderBilled {
            account: account.clone(),
            number,
        })?;
        context.add(event.key(account)).await?;
        Ok(())
    }
}

struct Audit;

impl Handler<OrderBilled, PgStorage> for Audit {
    async fn handle(&self, bill: OrderBilled, context: &mut Context<PgStorage>) -> HandlerResult {
        sqlx::query("INSERT INTO audit (account, number) VALUES ($1, $2)")
            .bind(bill.account)
            .bind(bill.number)
            .execute(context.db())
            .await?;
        Ok(())
    }
}

/// How many accounts each writer has. The orders of an account have to stay in order.
const ACCOUNTS: usize = 5;

/// The settings that all programs of one run share.
#[derive(Clone)]
struct Run {
    /// The database schema, and the start of all queue names.
    name: String,
    postgres: String,
    rabbitmq: String,
}

impl Run {
    async fn pool(&self, size: u32) -> Result<PgPool> {
        let options: PgConnectOptions = self.postgres.parse()?;
        let options = options
            .application_name(&self.name)
            .options([("search_path", &self.name)]);
        Ok(PgPoolOptions::new()
            .max_connections(size)
            .connect_with(options)
            .await?)
    }

    fn storage(&self, pool: PgPool) -> Result<PgStorage> {
        Ok(PgStorage::with_schema(pool, &self.name)?)
    }
}

/// One of the programs that get killed.
async fn program(role: &str, run: Run) -> Result {
    let storage = run.storage(run.pool(10).await?)?;
    let rabbit = RabbitMq::new(&run.rabbitmq)?;
    let backoff = Backoff::new(Duration::from_millis(50), Duration::from_secs(2));
    let queue = |name: &str| format!("{}-{name}", run.name);
    let _running = match role {
        "relay" => Relay::new(storage, rabbit)
            .send_timeout(Duration::from_secs(1))
            .lease(Duration::from_secs(2))
            .spawn(),
        "billing" => Endpoint::new(queue("billing"), storage, rabbit)
            .on::<OrderPlaced, _>(Billing)
            .in_order()
            .concurrency(6)
            .attempts(1000, backoff)
            .spawn(),
        "audit" => Endpoint::new(queue("audit"), storage, rabbit)
            .on::<OrderBilled, _>(Audit)
            .concurrency(6)
            .attempts(1000, backoff)
            .spawn(),
        _ => return Err(format!("unknown program {role}").into()),
    };
    std::future::pending().await
}

/// What the programs tell in their logs.
struct Seen {
    copies: AtomicU64,
    strange: AtomicU64,
    /// Everything, to find out what went wrong.
    log: Mutex<File>,
}

impl Seen {
    fn write(&self, line: std::fmt::Arguments<'_>) {
        // The test itself does not depend on this file.
        let _ = writeln!(self.log.lock().unwrap(), "{line}");
    }
}

fn start(role: &str, run: &Run, seen: &Arc<Seen>) -> Result<Child> {
    let mut child = Command::new(env::current_exe()?)
        .args([role, &run.name])
        .env("PACKHORSE_POSTGRES", &run.postgres)
        .env("PACKHORSE_RABBITMQ", &run.rabbitmq)
        .env(
            "RUST_LOG",
            "packhorse=debug,packhorse_core=debug,packhorse_rabbitmq=debug",
        )
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true)
        .spawn()?;
    let mut lines = BufReader::new(child.stdout.take().ok_or("no output")?).lines();
    let seen = seen.clone();
    let name = format!("{role} {}", child.id().unwrap_or(0));
    tokio::spawn(async move {
        while let Ok(Some(line)) = lines.next_line().await {
            seen.write(format_args!("{name}: {line}"));
            if line.contains("dropped a copy") {
                seen.copies.fetch_add(1, Ordering::Relaxed);
            } else if line.contains("put aside") || line.contains("panic") {
                seen.strange.fetch_add(1, Ordering::Relaxed);
                println!("{name}: {line}");
            }
        }
    });
    Ok(child)
}

/// Passes connections on to RabbitMQ until they are cut.
async fn cuttable(rabbitmq: &str) -> Result<(String, watch::Sender<u32>)> {
    let (credentials, server) = rabbitmq
        .strip_prefix("amqp://")
        .and_then(|rest| rest.split_once('@'))
        .ok_or("expected an address like amqp://user:password@host:port")?;
    let server = server.split('/').next().unwrap_or(server).to_owned();
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let address = format!("amqp://{credentials}@{}", listener.local_addr()?);
    let (cut, _) = watch::channel(0);
    let sender = cut.clone();
    tokio::spawn(async move {
        while let Ok((mut client, _)) = listener.accept().await {
            let (server, mut cut) = (server.clone(), cut.subscribe());
            tokio::spawn(async move {
                let Ok(mut server) = TcpStream::connect(server).await else {
                    return;
                };
                tokio::select! {
                    _ = copy_bidirectional(&mut client, &mut server) => {}
                    _ = cut.changed() => {}
                }
            });
        }
    });
    Ok((address, sender))
}

/// Stores orders, some of which are undone, until told to stop.
async fn place_orders(run: Run, writer: usize, until: Instant) -> Result {
    let pool = run.pool(2).await?;
    let outbox = Outbox::new(run.storage(pool.clone())?);
    let mut numbers = [0; ACCOUNTS];
    while Instant::now() < until {
        let account = fastrand::usize(0..ACCOUNTS);
        numbers[account] += 1;
        let (account, number) = (format!("account{writer}-{account}"), numbers[account]);
        let result: Result = async {
            let mut tx = pool.begin().await?;
            sqlx::query("INSERT INTO placed (account, number) VALUES ($1, $2)")
                .bind(&account)
                .bind(number)
                .execute(&mut *tx)
                .await?;
            let event = Outgoing::publish(&OrderPlaced {
                account: account.clone(),
                number,
            })?;
            outbox.add(&mut tx, event.key(&account)).await?;
            if fastrand::u8(0..10) > 0 {
                tx.commit().await?;
            }
            Ok(())
        }
        .await;
        // Its connections are cut as well. The database knows whether the commit worked.
        if result.is_err() {
            sleep(Duration::from_millis(50)).await;
        }
        sleep(Duration::from_millis(fastrand::u64(0..6))).await;
    }
    Ok(())
}

/// Deletes what this run made in RabbitMQ. Otherwise the events of the next one go there, too.
async fn clean_up(rabbitmq: &str, name: &str) -> Result {
    let connection = lapin::Connection::connect(rabbitmq, Default::default()).await?;
    let channel = connection.create_channel().await?;
    for endpoint in ["billing", "audit"] {
        for suffix in ["", "_error"] {
            let queue = format!("{name}-{endpoint}{suffix}");
            channel
                .queue_delete(queue.into(), Default::default())
                .await?;
        }
        let exchange = format!("{name}-{endpoint}");
        channel
            .exchange_delete(exchange.into(), Default::default())
            .await?;
    }
    Ok(())
}

async fn numbers(pool: &PgPool, table: &str) -> Result<BTreeMap<String, Vec<i64>>> {
    let sql = format!("SELECT account, number FROM {table} ORDER BY position");
    let rows: Vec<(String, i64)> = sqlx::query_as(AssertSqlSafe(sql)).fetch_all(pool).await?;
    let mut numbers: BTreeMap<_, Vec<_>> = BTreeMap::new();
    for (account, number) in rows {
        numbers.entry(account).or_default().push(number);
    }
    Ok(numbers)
}

async fn supervise(seconds: u64) -> Result {
    let postgres = env::var("PACKHORSE_POSTGRES")?;
    let (rabbitmq, cut) = cuttable(&env::var("PACKHORSE_RABBITMQ")?).await?;
    let run = Run {
        name: format!("crash_{}", std::process::id()),
        postgres,
        rabbitmq,
    };
    let pool = run.pool(3).await?;
    let schema = &run.name;
    run.storage(pool.clone())?.install().await?;
    for table in ["placed", "bill", "audit"] {
        // Without a unique key, so that the test sees when something is done twice.
        sqlx::raw_sql(AssertSqlSafe(format!(
            "CREATE TABLE {schema}.{table} (
                position bigint GENERATED ALWAYS AS IDENTITY, account text, number bigint)"
        )))
        .execute(&pool)
        .await?;
    }

    let log = env::temp_dir().join(format!("{schema}.log"));
    let seen = Arc::new(Seen {
        copies: AtomicU64::new(0),
        strange: AtomicU64::new(0),
        log: Mutex::new(File::create(&log)?),
    });
    let roles = ["relay", "relay", "billing", "billing", "audit", "audit"];
    let mut programs: Vec<Child> = roles
        .iter()
        .map(|role| start(role, &run, &seen))
        .collect::<Result<_>>()?;
    // An event that no endpoint wants yet is dropped, so wait for the endpoints.
    sleep(Duration::from_secs(3)).await;

    let begin = Instant::now();
    let until = begin + Duration::from_secs(seconds);
    let mut writers = JoinSet::new();
    for writer in 0..4 {
        writers.spawn(place_orders(run.clone(), writer, until));
    }
    let (mut kills, mut cuts, mut database_cuts) = (0, 0, 0);
    while Instant::now() < until {
        sleep(Duration::from_millis(fastrand::u64(50..700))).await;
        match fastrand::u8(0..8) {
            0 => {
                cut.send_modify(|cuts| *cuts += 1);
                cuts += 1;
            }
            1 | 2 => {
                let sql = "SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                    WHERE application_name = $1 AND pid <> pg_backend_pid()
                    ORDER BY random() LIMIT 5";
                sqlx::query(sql).bind(schema).execute(&pool).await?;
                database_cuts += 5;
            }
            _ => {
                let victim = fastrand::usize(0..programs.len());
                programs[victim].kill().await?;
                programs[victim] = start(roles[victim], &run, &seen)?;
                kills += 1;
            }
        }
    }
    while let Some(writer) = writers.join_next().await {
        writer??;
    }

    let placed = numbers(&pool, "placed").await?;
    let count =
        |numbers: &BTreeMap<String, Vec<i64>>| numbers.values().map(Vec::len).sum::<usize>();
    let total = count(&placed);
    let calm = Instant::now();
    let mut last = (0, Instant::now());
    loop {
        let billed = count(&numbers(&pool, "bill").await?);
        let audited = count(&numbers(&pool, "audit").await?);
        let copies = seen.copies.load(Ordering::Relaxed);
        seen.write(format_args!(
            "{:.1} s after the last harm: {billed} billed and {audited} audited of {total}, \
             {copies} copies",
            calm.elapsed().as_secs_f32()
        ));
        // How long it takes depends on the computer, but it has to go on.
        if billed + audited > last.0 {
            last = (billed + audited, Instant::now());
        }
        if audited >= total || last.1.elapsed() > Duration::from_secs(30) {
            break;
        }
        sleep(Duration::from_millis(200)).await;
    }
    let settled = calm.elapsed();
    // Time for copies to do harm, if they can.
    sleep(Duration::from_secs(4)).await;

    let billed = numbers(&pool, "bill").await?;
    let audited = numbers(&pool, "audit").await?;
    println!(
        "{total} orders in {seconds} s, {kills} programs killed, {cuts} times all connections to \
         RabbitMQ and {database_cuts} connections to PostgreSQL cut, {} copies dropped, all done \
         {:.1} s after the last harm",
        seen.copies.load(Ordering::Relaxed),
        settled.as_secs_f32(),
    );
    let mut problems = Vec::new();
    if billed != placed {
        problems.push(format!(
            "{} orders were billed: lost, twice or out of order",
            count(&billed)
        ));
    }
    let set = |numbers: &BTreeMap<String, Vec<i64>>| -> BTreeSet<(String, i64)> {
        let pairs = numbers
            .iter()
            .flat_map(|(a, n)| n.iter().map(|n| (a.clone(), *n)));
        pairs.collect()
    };
    if count(&audited) != total || set(&audited) != set(&placed) {
        problems.push(format!("{} bills were audited", count(&audited)));
    }
    if seen.strange.load(Ordering::Relaxed) > 0 {
        problems.push("a message was put aside".into());
    }
    for mut program in programs {
        program.kill().await?;
    }
    if problems.is_empty() {
        clean_up(&env::var("PACKHORSE_RABBITMQ")?, schema).await?;
        sqlx::raw_sql(AssertSqlSafe(format!("DROP SCHEMA {schema} CASCADE")))
            .execute(&pool)
            .await?;
        std::fs::remove_file(log)?;
        println!("every order was billed and audited exactly once, and billed in order");
        Ok(())
    } else {
        Err(format!(
            "{} (the tables are still in the schema {schema}, the logs in {})",
            problems.join("; "),
            log.display()
        )
        .into())
    }
}

#[tokio::main]
async fn main() -> Result {
    let arguments: Vec<String> = env::args().skip(1).collect();
    match &arguments[..] {
        [seconds] => supervise(seconds.parse()?).await,
        [role, name] => {
            tracing_subscriber::fmt()
                .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
                .with_ansi(false)
                .init();
            let run = Run {
                name: name.clone(),
                postgres: env::var("PACKHORSE_POSTGRES")?,
                rabbitmq: env::var("PACKHORSE_RABBITMQ")?,
            };
            program(role, run).await
        }
        _ => Err("usage: packhorse-crashtest SECONDS".into()),
    }
}
