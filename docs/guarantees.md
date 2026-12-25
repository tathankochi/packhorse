# Guarantees

## What you get

**A message is sent if and only if its transaction was committed.** `Outbox` writes the message
with your connection. There is no moment at which only one of the two exists.

**A message in the outbox is sent at least once.** It leaves the outbox after RabbitMQ has
confirmed that it stored it. If the relay dies in between, the message is sent again, with the
same id.

**The work of a handler is committed exactly once per message and endpoint.** The endpoint opens a
transaction, notes the id of the message, and gives the transaction to the handler. The note, the
work of the handler and the messages that it publishes are committed together or not at all. A copy
finds the note and is dropped. A copy that arrives while the first one is still in work waits for
its end.

**Messages with the same key are sent in the order in which their transactions were committed.**
Set the key with `Outgoing::key`. Transactions that store messages with the same key wait for each
other, from the first such message to the commit. Without this, a transaction that started earlier
could commit later, and its message would be overtaken.

**With `Endpoint::in_order`, messages with the same key are also handled in that order.** Without
it, this is only true as long as the endpoint runs in one process and no message fails.

## What you don't get

**Exactly once outside of the transaction.** If a handler sends an email or calls another service,
that can happen twice: the program may die after the call and before the commit. Give the other
side something to recognise a repetition with, for example `context.incoming().id()`.

**Copies are recognised forever.** The endpoint remembers messages for 7 days
(`Endpoint::remember`). A copy that arrives later is handled again. In practice this matters when
someone moves old messages from an error queue back.

**Order across failures.** When a message is put aside after too many failures, the ones behind it
go on. If they must not, make the handler check it, for example with a version number in the
message.

**Order between different keys, or without a key.**

**A place for events that no one wants.** Like in MassTransit, an event goes to the queues that
exist when it is sent. An endpoint that is started for the first time gets the events from then
on. Start new endpoints before the services that publish for them.

## Which failures are covered

| What happens | What follows |
| --- | --- |
| A program is killed | Its messages are sent or handled by another one, or after the restart. The messages that a relay was working on wait for the end of its lease (30 s) |
| The broker is away | Messages wait in the outbox. This does not count as a failed attempt |
| The database is away | Messages wait in RabbitMQ. This does not count as a failed attempt either |
| The answer to a commit is lost | The message is tried again. If the commit had worked, the note in the inbox shows it |
| A handler returns an error, panics or takes too long | Everything is undone, and the message is tried again. After 5 attempts it goes to the queue `NAME_error` |
| A message makes the whole program crash | RabbitMQ counts the deliveries and moves the message to `NAME_error` after 20 |
| RabbitMQ refuses a message, for example because it is too large | It is tried again. After 10 attempts it goes to the table `packhorse.dead` |

All numbers can be changed.

Two things have to be true for all of this: PostgreSQL does not lose committed transactions
(`synchronous_commit` is not `off`, and a failover does not lose any), and RabbitMQ does not lose
confirmed messages (the queues are quorum queues, unless you use queues that exist already).
