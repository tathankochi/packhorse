# Running it

## Setup

`PgStorage::install` creates the schema `packhorse` with its tables and functions. If you prefer
to do this with your own migrations, take the text from `PgStorage::schema_sql`.

Each service has its own outbox and inbox, in its own database. Two services that share a database
use different schemas: `PgStorage::with_schema`.

Run at least one `Relay` per outbox. It can run inside the service or as a program of its own, and
several of them share the work.

Call `stop` on relays and endpoints before the program ends. Nothing is lost without it, but
messages in work are then delayed until the lease ends.

### Database connections

- An endpoint uses one connection for each message in work (`Endpoint::concurrency`, 16), plus one
  now and then. If your handlers take more connections from the same pool, it needs room for them
  too, or handlers wait for each other.
- A relay uses one connection to work and one to hear about new messages.

The relay hears about new messages through `LISTEN` and `NOTIFY`. With a connection pooler that
does not support this, such as PgBouncer in transaction mode, it looks once per second
(`Relay::poll`).

### Other languages and database libraries

The outbox can be filled with any client, as part of any transaction:

```sql
SELECT packhorse.send(
    gen_random_uuid(),                     -- the id of the message
    'topic:Shop.Contracts:OrderPlaced',    -- or 'queue:NAME'
    'customer-1',                          -- the key, or NULL
    'application/vnd.masstransit+json',
    convert_to('{"messageId": "...", "messageType": ["urn:message:Shop.Contracts:OrderPlaced"], "message": {}}', 'UTF8')
);
```

The id must be the same as `messageId` in the body. In Rust, `Outgoing::into_parcel` makes all five
values.

## What to watch

How many messages wait, and for how long:

```sql
SELECT count(*), now() - min(created_at) AS oldest FROM packhorse.outbox;
```

Messages that RabbitMQ refuses at the moment, and those that were given up:

```sql
SELECT id, destination, failures, error FROM packhorse.outbox WHERE failures > 0;
SELECT id, destination, died_at, error FROM packhorse.dead;
```

And in RabbitMQ the length of the queues that end in `_error` and `_skipped`.

Everything unusual is also written to the log through `tracing`. Problems that solve themselves are
warnings. A message that was put aside is an error.

## Messages that were put aside

**In `NAME_error`** are messages whose handler failed too often. The header `MT-Fault-Message` has
the last error. When the cause is gone, move them back to the queue `NAME`, for example with the
shovel plugin of RabbitMQ. The note in the inbox was undone with the failed work, so they are
handled as if they were new.

**In `NAME_skipped`** are messages that the endpoint has no handler for. Often a handler was
removed, but the binding between the exchanges in RabbitMQ is still there. Remove it there.

**In the table `packhorse.dead`** are messages that never reached RabbitMQ. To try one again:

```sql
WITH again AS (DELETE FROM packhorse.dead WHERE id = '...' RETURNING *)
SELECT packhorse.send(id, destination, key, content_type, body) FROM again;
```

## Speed

Measured with `cargo run --release -p packhorse --example speed`: Windows 11, 12 logical
processors, PostgreSQL 18 and RabbitMQ 4.4 on the same computer, with default settings except for
only 64 MB of shared buffers in PostgreSQL. One relay, and one endpoint that handles 32 messages at
a time and inserts one row for each.

| | sent per second | handled per second |
| --- | --- | --- |
| 20,000 keys | 8,600 | 4,300 |
| 10 keys | 1,100 | 3,200 |
| 1 key | 390 | 300 |

Messages with the same key go one after the other, and each one waits until RabbitMQ has stored the
one before. So the speed for one key depends on how fast RabbitMQ writes to its disk. Use keys that
are as small as your need for order: the order or the customer, not the country. Messages without a
key are as fast as many keys.

## Limits

- **Long transactions in PostgreSQL** slow the outbox down. As long as one is open, the rows of
  messages that were sent cannot be cleaned up, and the relay has to step over them. The same is
  true for every queue in PostgreSQL.
- **Many messages behind a failed one.** Messages with the same key wait when an earlier one was
  refused. If more than 10,000 wait like this, 1 in 64 of the other keys waits as well, until the
  first message is sent or given up.
- **Transactions with the same key** wait for each other. Two transactions that store messages with
  the same two keys in a different order can block each other; PostgreSQL ends one of them with an
  error then. Always use the same order.
- **Many keys in one transaction.** Each key takes a lock until the commit, and PostgreSQL has room
  for about 6,000 of them with its default settings. After that the transaction fails with "out of
  shared memory". Commit more often, raise `max_locks_per_transaction`, or leave the key out where
  the order does not matter.
- **`NOTIFY`** makes PostgreSQL commit such transactions one after the other. This only matters with
  thousands of commits per second.
- **Large messages.** RabbitMQ refuses messages over 16 MiB by default. Put large data somewhere
  else and send its address.
