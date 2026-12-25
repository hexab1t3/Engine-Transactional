using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Engine.Infrastructure;

public sealed record ReceivedMessage(string? MessageId, ReadOnlyMemory<byte> Body, bool Redelivered);

public enum Delivery
{
    /// <summary>Atendido: el broker lo borra.</summary>
    Done,
    /// <summary>Falla pasajera: vuelve a la cola después de una pausa.</summary>
    Retry,
    /// <summary>Nunca se va a poder atender: sale de la cola.</summary>
    Discard
}

/// <summary>
/// Lee la cola de transferencias. Confirma cada mensaje después de atenderlo, nunca antes: si el proceso muere
/// a la mitad, RabbitMQ lo entrega otra vez.
/// </summary>
public sealed class RabbitMqConsumer(RabbitMqOptions options)
{
    private const ushort Concurrency = 8;
    private static readonly TimeSpan RetryDelay = TimeSpan.FromSeconds(1);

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
        // Sin este límite, RabbitMQ manda toda la cola al primer consumidor y los demás se quedan sin trabajo.
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: Concurrency * 2, global: false, ct);

        var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        channel.ChannelShutdownAsync += (_, reason) => Closed(reason.ReplyText);
        var consumer = new AsyncEventingBasicConsumer(channel);
        // El broker también puede cancelar solo al consumidor, por ejemplo si alguien borra la cola.
        consumer.UnregisteredAsync += (_, _) => Closed("el broker canceló al consumidor");
        consumer.ReceivedAsync += async (_, message) =>
        {
            var delivery = await handle(
                new(message.BasicProperties.MessageId, message.Body, message.Redelivered), ct);
            if (delivery == Delivery.Retry) await Task.Delay(RetryDelay, ct);

            if (delivery == Delivery.Done)
                await channel.BasicAckAsync(message.DeliveryTag, multiple: false, ct);
            else
                await channel.BasicNackAsync(message.DeliveryTag, multiple: false,
                    requeue: delivery == Delivery.Retry, ct);
        };
        await channel.BasicConsumeAsync(options.ProcessQueue, autoAck: false, consumer, ct);
        await closed.Task.WaitAsync(ct);

        Task Closed(string reason)
        {
            closed.TrySetException(new IOException($"Se cerró la conexión con RabbitMQ: {reason}"));
            return Task.CompletedTask;
        }
    }
}
