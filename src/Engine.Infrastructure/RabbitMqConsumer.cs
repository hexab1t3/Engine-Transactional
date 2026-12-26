using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Engine.Infrastructure;

/// <param name="Attempt">1 la primera vez; sube con cada reintento.</param>
public sealed record ReceivedMessage(string? MessageId, ReadOnlyMemory<byte> Body, bool Redelivered, int Attempt = 1);

public enum Delivery
{
    /// <summary>Atendido: el broker lo borra.</summary>
    Done,
    /// <summary>Falla pasajera: se intenta otra vez, con esperas cada vez más largas.</summary>
    Retry,
    /// <summary>Nunca se va a poder atender: va a la cola de mensajes muertos sin reintentos.</summary>
    Discard
}

/// <summary>
/// Lee la cola de transferencias. Confirma cada mensaje después de atenderlo, nunca antes: si el proceso muere
/// a la mitad, RabbitMQ lo entrega otra vez.
/// </summary>
public sealed class RabbitMqConsumer(RabbitMqOptions options)
{
    private const ushort Concurrency = 8;
    public const string AttemptHeader = "x-attempt";
    public const string ReasonHeader = "x-dead-reason";

    /// <summary>Atiende mensajes hasta que se cancela. Lanza una excepción si se pierde la conexión.</summary>
    public async Task RunAsync(Func<ReceivedMessage, CancellationToken, Task<Delivery>> handle, CancellationToken ct)
    {
        // La reconexión la decide quien llama, igual que en RabbitMqPublisher.
        var factory = new ConnectionFactory { Uri = options.Uri, AutomaticRecoveryEnabled = false };
        await using var connection = await factory.CreateConnectionAsync("engine-settlement", ct);
        await using var channel = await connection.CreateChannelAsync(new CreateChannelOptions(
            publisherConfirmationsEnabled: false, publisherConfirmationTrackingEnabled: false,
            consumerDispatchConcurrency: Concurrency), ct);
        await options.DeclareAsync(channel, ct);
        await using var outgoing = await connection.CreateChannelAsync(new CreateChannelOptions(
            publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
        using var gate = new SemaphoreSlim(1, 1);
        // Sin este límite, RabbitMQ manda toda la cola al primer consumidor y los demás se quedan sin trabajo.
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: Concurrency * 2, global: false, ct);

        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.ChannelShutdownAsync += (_, reason) => Closed(reason.ReplyText);
        // Sin este canal no se puede apartar ni reintentar nada: es mejor reconectar que dejar mensajes en la mano.
        outgoing.ChannelShutdownAsync += (_, reason) => Closed(reason.ReplyText);
        var consumer = new AsyncEventingBasicConsumer(channel);
        // El broker también puede cancelar solo al consumidor, por ejemplo si alguien borra la cola.
        consumer.UnregisteredAsync += (_, _) => Closed("el broker canceló al consumidor");
        consumer.ReceivedAsync += async (_, message) =>
        {
            var attempt = AttemptOf(message.BasicProperties);
            var delivery = await handle(
                new(message.BasicProperties.MessageId, message.Body, message.Redelivered, attempt), ct);
            // Primero se guarda la copia y después se confirma el original. Si el proceso muere entre los dos, el
            // mensaje queda repetido, que no hace daño; al revés, se perdería.
            if (delivery == Delivery.Retry && attempt <= options.RetryDelays.Count)
                await ForwardAsync(options.RetryQueue(options.RetryDelays[attempt - 1]), message, attempt + 1, reason: null);
            else if (delivery != Delivery.Done)
                await ForwardAsync(options.DeadLetterQueue, message, attempt,
                    delivery == Delivery.Discard ? "discarded" : "retries-exhausted");
            await channel.BasicAckAsync(message.DeliveryTag, multiple: false, ct);
        };
        await channel.BasicConsumeAsync(options.ProcessQueue, autoAck: false, consumer, ct);
        await closed.Task.WaitAsync(ct);

        async Task ForwardAsync(string queue, BasicDeliverEventArgs message, int attempt, string? reason)
        {
            var properties = new BasicProperties(message.BasicProperties)
            {
                DeliveryMode = DeliveryModes.Persistent,
                Headers = new Dictionary<string, object?> { [AttemptHeader] = attempt }
            };
            if (reason is not null) properties.Headers[ReasonHeader] = reason;
            await gate.WaitAsync(ct);
            try
            {
                await outgoing.BasicPublishAsync("", queue, mandatory: true, properties, message.Body, ct);
            }
            finally
            {
                gate.Release();
            }
        }

        Task Closed(string reason)
        {
            closed.TrySetException(new IOException($"Se cerró la conexión con RabbitMQ: {reason}"));
            return Task.CompletedTask;
        }
    }

    private static int AttemptOf(IReadOnlyBasicProperties properties) =>
        properties.Headers?.TryGetValue(AttemptHeader, out var value) == true && value is int attempt and > 0 ? attempt : 1;
}
