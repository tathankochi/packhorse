# Contributing

Bug reports, questions and changes are welcome. For anything larger than a fix, please open an issue
first, so that we can agree on the direction before you spend your time.

## Setup

You need Rust, and PostgreSQL and RabbitMQ for some of the tests:

```sh
docker compose up --detach --wait
export PACKHORSE_POSTGRES=postgres://postgres:postgres@localhost/postgres
export PACKHORSE_RABBITMQ=amqp://guest:guest@localhost:5672
cargo test --workspace --all-features
```

Without the servers, `cargo test -p packhorse-core --all-features` runs everything that does not
need them, including the simulation.

Before you open a pull request:

```sh
cargo fmt --all
cargo clippy --workspace --all-targets --all-features -- -D warnings
```

## Where things are

| | |
| --- | --- |
| `crates/core` | Messages, relay, endpoint, and the traits `Storage` and `Broker`. Knows nothing about PostgreSQL or RabbitMQ |
| `crates/postgres` | `Storage` for PostgreSQL. Most of it is in `schema.sql` |
| `crates/rabbitmq` | `Broker` for RabbitMQ |
| `crates/packhorse` | Puts them together. This is what people use |
| `crates/crashtest` | Kills real programs and looks whether anything was lost |
| `interop/masstransit` | The .NET side of the test with MassTransit |

## Tests

This library is only worth something if its [guarantees](docs/guarantees.md) hold when things go
wrong, so the tests are mostly about that.

A change of the relay or an endpoint should survive more than the default number of simulated runs:

```sh
PACKHORSE_SEEDS=0..20000 cargo test --release -p packhorse-core --all-features --test simulation
```

When a run fails, the output has its number. The same number gives the same run again.

A change of the storage, the broker or the relay should also survive the crash test, a few times:

```sh
cargo run --release -p packhorse-crashtest -- 30
```

When it fails, the tables, queues and a log of all programs are kept.

For a bug, please write the test first and see it fail. If the bug needs luck to show up, make the
bad moment happen on purpose instead of repeating the test until it does.

The test with the real MassTransit needs the .NET SDK. See the top of
`crates/packhorse/tests/masstransit.rs`.

## A new database or broker

Implement `Storage` or `Broker` from `packhorse-core`. For a storage, `testing::check_storage` checks
all promises that the rest of the library builds on. Please open an issue before you start.
