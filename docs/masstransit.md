# Working with MassTransit

packhorse reads and writes the JSON envelope of MassTransit 8 (`application/vnd.masstransit+json`)
and uses the same exchanges and queues in RabbitMQ. This is tested against the real MassTransit 8.

## Names

The name of a message is the namespace and the name of the .NET type:

```csharp
namespace Shop.Contracts;
public record OrderPlaced { public Guid OrderId { get; init; } }
```

```rust,ignore
#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrderPlaced { order_id: Uuid }

impl Message for OrderPlaced {
    const NAME: &'static str = "Shop.Contracts:OrderPlaced";
}
```

- MassTransit writes the names of fields in camel case, hence `rename_all`.
- A `decimal` comes from .NET as text, such as `"12.30"`. It accepts text and numbers. The type
  `Decimal` of the crate `rust_decimal` reads and writes text by default.
- .NET sends enums as numbers, unless it is told otherwise. In Rust, `serde_repr` helps.
- A handler for a .NET interface or base class gets all messages that implement it, when they come
  from .NET. A message from Rust has only its own name.

## What is translated

| MassTransit | packhorse |
| --- | --- |
| `Publish` | `Outbox::publish`, `Context::publish` |
| `Send` to `queue:NAME` | `Outbox::send`, `Context::send` |
| `MessageId`, `CorrelationId`, `ConversationId`, `InitiatorId` | the same, see `Incoming` |
| Headers | `Outgoing::header`, `Incoming::header` |
| `TimeToLive` | `Outgoing::expires_in` |
| `ReceiveEndpoint` | `Endpoint` |
| `UseMessageRetry` | `Endpoint::attempts` |
| Entity Framework outbox | the outbox and inbox of packhorse, in their own tables |
| `NAME_error`, `NAME_skipped` | the same |

There is no counterpart yet for requests with responses, `Fault<T>` events, sagas, routing slips,
the message scheduler, and serializers other than JSON.

The key of a message travels in the header `packhorse-key`. .NET can set it too:

```csharp
await publishEndpoint.Publish(message, context => context.Headers.Set("packhorse-key", "customer-1"));
```

## Moving a service to Rust

1. Give the endpoint the name of the queue that the .NET service uses. A queue that exists is used
   as it is, and the queues `NAME_error` and `NAME_skipped` are made in the same way.
2. Start the Rust service. While both run, they share the messages.
3. Stop the .NET service. If something is wrong, start it again: it still finds its queues the way
   it made them.

The inbox of the .NET service is not known to packhorse. A message that was handled there and comes
again after the move is handled again.

A queue from MassTransit is a classic queue, unless `SetQuorumQueue` was used. Then only one server
of a RabbitMQ cluster has the messages, and a message that makes the program crash comes again
without an end. When no .NET service needs the queue any more, stop the endpoint, wait until the
queue is empty, delete it, and start the endpoint, which creates a better one.
`Endpoint::in_order` always needs a queue that packhorse created.

## New queues

A new queue is a quorum queue with a limit for deliveries. .NET services have to send to it with the
address `exchange:NAME`, as with every quorum queue. With `queue:NAME`, MassTransit declares the
queue without settings, and RabbitMQ refuses that.

If you cannot change the senders, use `RabbitMq::masstransit_queues`. New queues are then made like
those of MassTransit, with the disadvantages from above.
