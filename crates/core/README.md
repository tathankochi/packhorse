# packhorse-core

The core of [packhorse](https://github.com/tathankochi/packhorse): message envelopes, the relay that empties
the outbox, and the endpoint that handles messages. It knows no database and no broker, only the traits
`Storage` and `Broker`.

To add a database or a broker, use this crate. For everything else use `packhorse`, which contains it.
