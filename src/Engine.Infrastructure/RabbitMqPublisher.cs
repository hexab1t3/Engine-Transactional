using System.Text;
using Engine.Application;
using RabbitMQ.Client;

namespace Engine.Infrastructure;

public sealed class RabbitMqPublisher(Uri uri) : IEventPublisher, IAsyncDisposable
{
    public const string Exchange = "engine.events";
    public const string ProcessQueue = "tx.process";

    private readonly SemaphoreSlim _gate = new(1, 1);
    private IConnection? _connection;
    private IChannel? _channel;

    public async Task PublishAsync(OutboxEvent @event, CancellationToken ct)
    {
        // Un canal de RabbitMQ no se puede usar desde dos hilos a la vez.
        await _gate.WaitAsync(ct);
        try
        {
            var channel = await ChannelAsync(ct);
            var properties = new BasicProperties
            {
                MessageId = @event.Id.ToString(),
                Type = @event.Type,
                ContentType = "application/json",
                DeliveryMode = DeliveryModes.Persistent,
                Timestamp = new AmqpTimestamp(@event.OccurredAt.ToUnixTimeSeconds())
            };
            // Con las confirmaciones activas, esta espera termina cuando el broker aceptó el mensaje.
            // mandatory: una transferencia nueva sin cola que la reciba es un error, no un mensaje perdido.
            await channel.BasicPublishAsync(Exchange, @event.Type, mandatory: @event.Type == OutboxEvent.Submitted,
                properties, Encoding.UTF8.GetBytes(@event.Payload), ct);
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task<IChannel> ChannelAsync(CancellationToken ct)
    {
        if (_channel is { IsOpen: true }) return _channel;
        await CloseAsync();

        // La reconexión la hace el relevo al reintentar; así hay un solo lugar que decide cuándo.
        var factory = new ConnectionFactory { Uri = uri, AutomaticRecoveryEnabled = false };
        _connection = await factory.CreateConnectionAsync("engine-outbox", ct);
        _channel = await _connection.CreateChannelAsync(new CreateChannelOptions(
            publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true), ct);
        await _channel.ExchangeDeclareAsync(Exchange, ExchangeType.Topic, durable: true, cancellationToken: ct);
        await _channel.QueueDeclareAsync(ProcessQueue, durable: true, exclusive: false, autoDelete: false,
            cancellationToken: ct);
        await _channel.QueueBindAsync(ProcessQueue, Exchange, OutboxEvent.Submitted, cancellationToken: ct);
        return _channel;
    }

    private async Task CloseAsync()
    {
        if (_channel is not null) await _channel.DisposeAsync();
        if (_connection is not null) await _connection.DisposeAsync();
        (_channel, _connection) = (null, null);
    }

    public async ValueTask DisposeAsync()
    {
        await CloseAsync();
        _gate.Dispose();
    }
}
