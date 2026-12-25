# Changelog

The format is that of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and the versions
follow [Semantic Versioning](https://semver.org/). All crates in this repository have the same
version. Until 1.0, a new minor version may change the API and the tables.

## [Unreleased]

## [0.1.1] - 2026-12-25

The first version on crates.io. The code is that of 0.1.0.

### Added

- Each crate contains the texts of its licences.

## [0.1.0] - 2026-12-25

The first version.

### Added

- Outbox in PostgreSQL: messages are stored in the transaction of the application, from Rust or with
  the SQL function `packhorse.send`.
- Relay from the outbox to the broker. Several can share the work. Messages with the same key keep
  their order, an outage of the broker does not count as a failure, and messages that are refused
  too often go to the table `packhorse.dead`.
- Endpoints with an inbox: the work of a handler, the note that the message was handled and the
  messages it publishes are committed together. With retries, timeouts, queues for messages that
  failed, and on request strict order for each key.
- RabbitMQ with quorum queues, confirmed messages and a limit for deliveries.
- The message format, exchanges and queues of MassTransit 8. Its queues can be taken over and given
  back.
- Storage and broker in memory for the tests of handlers, and checks for other storages.

[Unreleased]: https://github.com/tathankochi/packhorse/compare/v0.1.1...main
[0.1.1]: https://github.com/tathankochi/packhorse/compare/v0.1.0...v0.1.1
[0.1.0]: https://github.com/tathankochi/packhorse/releases/tag/v0.1.0
