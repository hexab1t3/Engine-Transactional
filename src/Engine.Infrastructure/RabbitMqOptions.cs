using Engine.Application;
using RabbitMQ.Client;

namespace Engine.Infrastructure;

public sealed record RabbitMqOptions(Uri Uri, string Exchange = "engine.events", string ProcessQueue = "tx.process")
{
    /// <summary>La declaran el que publica y el que consume, así no importa cuál arranca primero.</summary>
    internal async Task DeclareAsync(IChannel channel, CancellationToken ct)
    {
        await channel.ExchangeDeclareAsync(Exchange, ExchangeType.Topic, durable: true, cancellationToken: ct);
        await channel.QueueDeclareAsync(ProcessQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
        await channel.QueueBindAsync(ProcessQueue, Exchange, OutboxEvent.Submitted, cancellationToken: ct);
    }
}
