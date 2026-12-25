//! Orders and invoices: two services in one program, to see how the parts fit together.
//!
//! ```text
//! docker compose up --detach --wait
//! cargo run -p packhorse --example orders
//! ```
//!
//! Stop RabbitMQ while it runs (`docker compose stop rabbitmq`), and start it again. No order is
//! lost.

use std::{env, time::Duration};

use packhorse::{
    Context, Endpoint, Handler, HandlerError, HandlerResult, Message, Outbox, Outgoing, PgStorage,
    RabbitMq, Relay,
};
use serde::{Deserialize, Serialize};
use tokio::{signal::ctrl_c, time::sleep};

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
        sqlx::query("INSERT INTO example.invoice (order_id, customer) VALUES ($1, $2)")
            .bind(order.order_id)
            .bind(&order.customer)
            .execute(context.db())
            .await?;
        // One in five fails, to show that nothing is left of the insert above.
        if fastrand::u8(0..5) == 0 {
            println!("  no luck with order {}, again", order.order_id);
            return Err(HandlerError::retry("the printer is out of paper"));
        }
        println!("  invoice for order {}", order.order_id);
        Ok(())
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(env::var("RUST_LOG").unwrap_or("error,packhorse=warn".into()))
        .init();
    let postgres = env::var("PACKHORSE_POSTGRES")
        .unwrap_or("postgres://postgres:postgres@localhost/postgres".into());
    let rabbitmq =
        env::var("PACKHORSE_RABBITMQ").unwrap_or("amqp://guest:guest@localhost:5672".into());

    let pool = sqlx::PgPool::connect(&postgres).await?;
    sqlx::raw_sql(
        "CREATE SCHEMA IF NOT EXISTS example;
         CREATE TABLE IF NOT EXISTS example.orders (
             id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY, customer text NOT NULL);
         CREATE TABLE IF NOT EXISTS example.invoice (order_id bigint, customer text NOT NULL)",
    )
    .execute(&pool)
    .await?;
    let storage = PgStorage::new(pool.clone());
    storage.install().await?;
    let rabbit = RabbitMq::new(&rabbitmq)?;

    // The service that sends invoices. Usually it has a database of its own.
    let endpoint = Endpoint::new("invoices", storage.clone(), rabbit.clone())
        .on::<OrderPlaced, _>(SendInvoice)
        .spawn();
    // A new endpoint gets the events from now on, so give it a moment to subscribe.
    sleep(Duration::from_secs(1)).await;

    // The service that takes orders.
    let relay = Relay::new(storage.clone(), rabbit).spawn();
    let outbox = Outbox::new(storage);
    println!("press Ctrl+C to stop");
    for customer in ["Ada", "Grace", "Edsger"].iter().cycle() {
        let mut tx = pool.begin().await?;
        let order_id: i64 =
            sqlx::query_scalar("INSERT INTO example.orders (customer) VALUES ($1) RETURNING id")
                .bind(customer)
                .fetch_one(&mut *tx)
                .await?;
        let event = Outgoing::publish(&OrderPlaced {
            order_id,
            customer: customer.to_string(),
        })?;
        // The key keeps the orders of one customer in order.
        outbox.add(&mut tx, event.key(*customer)).await?;
        tx.commit().await?;
        println!("order {order_id} by {customer}");

        tokio::select! {
            _ = ctrl_c() => break,
            () = sleep(Duration::from_secs(1)) => {}
        }
    }

    relay.stop().await;
    endpoint.stop().await;
    let missing: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM example.orders o
         WHERE NOT EXISTS (SELECT 1 FROM example.invoice i WHERE i.order_id = o.id)",
    )
    .fetch_one(&pool)
    .await?;
    println!("{missing} orders still wait for their invoice, they get it on the next start");
    Ok(())
}
