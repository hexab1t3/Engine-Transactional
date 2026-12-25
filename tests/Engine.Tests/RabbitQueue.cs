using Engine.Infrastructure;
using RabbitMQ.Client;

namespace Engine.Tests;

/// <summary>Exchange y cola propios en un RabbitMQ real, para que las pruebas no se roben mensajes entre sí.</summary>
public sealed class RabbitQueue : IAsyncDisposable
{
    private static readonly string Server = Environment.GetEnvironmentVariable("ENGINE_TEST_RABBIT")
        ?? "amqp://guest:guest@localhost:5672";

    public RabbitMqOptions Options { get; } =
        new(new Uri(Server), $"test.events.{Guid.NewGuid():N}", $"test.process.{Guid.NewGuid():N}");

    public Task<BasicGetResult?> GetAsync() => WithChannelAsync(c => c.BasicGetAsync(Options.ProcessQueue, autoAck: true));

    /// <summary>Mensajes listos en la cola; no cuenta los entregados que falta confirmar.</summary>
    public Task<uint> ReadyAsync() => WithChannelAsync(c => c.MessageCountAsync(Options.ProcessQueue));

    public async ValueTask DisposeAsync() => await WithChannelAsync(async c =>
    {
        await c.QueueDeleteAsync(Options.ProcessQueue);
        await c.ExchangeDeleteAsync(Options.Exchange);
        return true;
    });

    private async Task<T> WithChannelAsync<T>(Func<IChannel, Task<T>> action)
    {
        await using var connection = await new ConnectionFactory { Uri = Options.Uri }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        return await action(channel);
    }
}
