// The .NET side of the interoperability test. It is started by crates/packhorse/tests/masstransit.rs.
//
//   Program <rabbitmq uri> <prefix> [quorum]
//
// It has two endpoints made by MassTransit and publishes when it is told to on standard input.
// What it receives it writes to standard output, one line per message.

using System.Text.Json;
using MassTransit;

namespace Contracts.Orders
{
    public interface IOrderEvent
    {
        Guid OrderId { get; }
    }

    public record OrderPlaced : IOrderEvent
    {
        public Guid OrderId { get; init; }
        public string Customer { get; init; } = "";
        public decimal Total { get; init; }
        public long Big { get; init; }
        public DateTime PlacedAt { get; init; }
        public string? Note { get; init; }
        public List<OrderLine> Lines { get; init; } = [];
        public OrderKind Kind { get; init; }
    }

    public record OrderLine(string Product, int Count);

    public enum OrderKind
    {
        Normal,
        Express,
    }

    public record ShipOrder
    {
        public Guid OrderId { get; init; }
    }
}

namespace Interop
{
    using Contracts.Orders;

    public class Printer<T> : IConsumer<T> where T : class
    {
        public Task Consume(ConsumeContext<T> context)
        {
            var line = JsonSerializer.Serialize(new
            {
                type = typeof(T).Name,
                messageId = context.MessageId,
                conversationId = context.ConversationId,
                initiatorId = context.InitiatorId,
                correlationId = context.CorrelationId,
                sent = context.SentTime,
                tenant = context.Headers.Get<string>("tenant"),
                message = context.Message,
            });
            Console.WriteLine("RECEIVED " + line);
            return Task.CompletedTask;
        }
    }

    /// Fails, so that MassTransit moves the message to its error queue.
    public class Failing : IConsumer<ShipOrder>
    {
        public Task Consume(ConsumeContext<ShipOrder> context)
        {
            Console.WriteLine("FAILING " + context.Message.OrderId);
            throw new InvalidOperationException("no more boxes");
        }
    }

    public class Program
    {
        public static async Task Main(string[] args)
        {
            var prefix = args[1];
            var quorum = args.Contains("quorum");
            var bus = Bus.Factory.CreateUsingRabbitMq(cfg =>
            {
                cfg.Host(new Uri(args[0]));
                cfg.ReceiveEndpoint(prefix + "-dotnet", e =>
                {
                    if (quorum) e.SetQuorumQueue();
                    e.Consumer<Printer<OrderPlaced>>();
                    e.Consumer<Printer<ShipOrder>>();
                });
                cfg.ReceiveEndpoint(prefix + "-failing", e =>
                {
                    if (quorum) e.SetQuorumQueue();
                    e.ConfigureConsumeTopology = false;
                    e.Consumer<Failing>();
                });
            });
            await bus.StartAsync();
            Console.WriteLine("READY");

            while (Console.ReadLine() is { } line)
            {
                var words = line.Split(' ');
                var id = Guid.Parse(words[1]);
                switch (words[0])
                {
                    case "publish":
                        await bus.Publish(new OrderPlaced
                        {
                            OrderId = id,
                            Customer = "Zoë \"Z\" 📦",
                            Total = 12.30m,
                            Big = 9007199254740993,
                            PlacedAt = new DateTime(2026, 1, 2, 3, 4, 5, DateTimeKind.Utc),
                            Lines = [new OrderLine("box", 2)],
                            Kind = OrderKind.Express,
                        }, context =>
                        {
                            context.MessageId = id;
                            context.CorrelationId = id;
                            context.Headers.Set("tenant", "acme");
                            context.Headers.Set("packhorse-key", "customer-1");
                        });
                        break;
                    case "send":
                        var endpoint = await bus.GetSendEndpoint(new Uri(words[2]));
                        await endpoint.Send(new ShipOrder { OrderId = id }, context => context.MessageId = id);
                        break;
                }
                Console.WriteLine("DONE " + line);
            }
            await bus.StopAsync();
        }
    }
}
