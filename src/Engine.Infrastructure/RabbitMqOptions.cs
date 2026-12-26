using Engine.Application;
using RabbitMQ.Client;

namespace Engine.Infrastructure;

public sealed record RabbitMqOptions(Uri Uri, string Exchange = "engine.events", string ProcessQueue = "tx.process",
    string DeadLetterQueue = "tx.dlq")
{
    /// <summary>Espera antes de cada reintento. Agotados todos, el mensaje va a la cola de mensajes muertos.</summary>
    public IReadOnlyList<TimeSpan> RetryDelays { get; init; } =
    [
        TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(30), TimeSpan.FromMinutes(2), TimeSpan.FromMinutes(10)
    ];

    // La espera va en el nombre: RabbitMQ no deja cambiar el TTL de una cola que ya existe.
    internal string RetryQueue(TimeSpan delay) => $"{ProcessQueue}.retry.{(long)delay.TotalMilliseconds}";

    /// <summary>La declaran el que publica y el que consume, así no importa cuál arranca primero.</summary>
    internal async Task DeclareAsync(IChannel channel, CancellationToken ct)
    {
        await channel.ExchangeDeclareAsync(Exchange, ExchangeType.Topic, durable: true, cancellationToken: ct);
        await QueueAsync(ProcessQueue);
        await channel.QueueBindAsync(ProcessQueue, Exchange, OutboxEvent.Submitted, cancellationToken: ct);
        await QueueAsync(DeadLetterQueue);
        // Nadie consume estas colas: al vencer el TTL, RabbitMQ regresa el mensaje a la cola de trabajo.
        // Hay una por espera porque una cola solo vence por el frente; mezcladas, la larga detendría a la corta.
        foreach (var delay in RetryDelays)
            await QueueAsync(RetryQueue(delay), new Dictionary<string, object?>
            {
                ["x-message-ttl"] = (long)delay.TotalMilliseconds,
                ["x-dead-letter-exchange"] = "",
                ["x-dead-letter-routing-key"] = ProcessQueue
            });

        Task QueueAsync(string name, IDictionary<string, object?>? arguments = null) => channel.QueueDeclareAsync(
            name, durable: true, exclusive: false, autoDelete: false, arguments, cancellationToken: ct);
    }
}
