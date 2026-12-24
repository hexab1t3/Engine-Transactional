using System.Collections.Concurrent;
using System.Text.Json;
using Engine.Application;
using Engine.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace Engine.Tests;

public class OutboxTests(PostgresFixture pg) : IClassFixture<PostgresFixture>, IAsyncLifetime
{
    private static readonly Uri Rabbit = new(Environment.GetEnvironmentVariable("ENGINE_TEST_RABBIT")
        ?? "amqp://guest:guest@localhost:5672");
    private readonly PostgresOutbox _outbox = new(pg.Db, TimeProvider.System);

    private sealed class FakePublisher(int failAfter = int.MaxValue) : IEventPublisher
    {
        public ConcurrentQueue<OutboxEvent> Sent { get; } = new();

        public async Task PublishAsync(OutboxEvent @event, CancellationToken ct)
        {
            await Task.Yield();
            if (Sent.Count >= failAfter) throw new IOException("broker caído");
            Sent.Enqueue(@event);
        }
    }

    // Cada prueba empieza con el buzón vacío.
    public async Task InitializeAsync()
    {
        while (await pg.Service.SettleNextAsync()) { }
        await _outbox.RelayAsync(new FakePublisher(), 10_000, default);
    }

    public Task DisposeAsync() => Task.CompletedTask;

    private Task<long> PendingAsync() =>
        pg.ScalarAsync<long>("SELECT count(*) FROM outbox WHERE published_at IS NULL");

    private async Task<SubmitTransferCommand> SubmitAsync(decimal balance = 100m, decimal amount = 10m)
    {
        var command = new SubmitTransferCommand(Guid.NewGuid(), await pg.AccountAsync(balance), await pg.AccountAsync(0m), amount, "MXN");
        await pg.Service.SubmitAsync(command);
        return command;
    }

    [Fact]
    public async Task A_retry_does_not_announce_the_transfer_twice()
    {
        var command = await SubmitAsync();
        await Task.WhenAll(Enumerable.Range(0, 10).Select(_ => pg.Service.SubmitAsync(command)));

        var publisher = new FakePublisher();
        Assert.Equal(1, await _outbox.RelayAsync(publisher, 100, default));
        var sent = Assert.Single(publisher.Sent);
        Assert.Equal(OutboxEvent.Submitted, sent.Type);
        Assert.Equal(10m, JsonDocument.Parse(sent.Payload).RootElement.GetProperty("amount").GetDecimal());
    }

    [Theory]
    [InlineData(100, OutboxEvent.Completed, null)]
    [InlineData(5, OutboxEvent.Failed, "INSUFFICIENT_FUNDS")]
    public async Task Settling_announces_the_result(decimal balance, string type, string? reason)
    {
        await SubmitAsync(balance);
        Assert.True(await pg.Service.SettleNextAsync());

        var publisher = new FakePublisher();
        await _outbox.RelayAsync(publisher, 100, default);
        Assert.Equal([OutboxEvent.Submitted, type], publisher.Sent.Select(e => e.Type));
        Assert.Equal(reason, JsonDocument.Parse(publisher.Sent.Last().Payload).RootElement
            .GetProperty("failure_reason").GetString());
    }

    [Fact]
    public async Task When_the_broker_fails_midway_only_the_rest_is_sent_again()
    {
        for (var i = 0; i < 5; i++) await SubmitAsync();

        var failing = new FakePublisher(failAfter: 2);
        await Assert.ThrowsAsync<IOException>(() => _outbox.RelayAsync(failing, 100, default));
        var healthy = new FakePublisher();
        Assert.Equal(3, await _outbox.RelayAsync(healthy, 100, default));

        Assert.Equal(5, failing.Sent.Concat(healthy.Sent).Select(e => e.Id).Distinct().Count());
        Assert.Equal(0, await _outbox.RelayAsync(healthy, 100, default));
    }

    [Fact]
    public async Task Eight_relays_at_once_do_not_repeat_or_lose_events()
    {
        for (var i = 0; i < 120; i++) await SubmitAsync();

        var publisher = new FakePublisher();
        await Task.WhenAll(Enumerable.Range(0, 8).Select(async _ =>
        {
            while (await _outbox.RelayAsync(publisher, 7, default) > 0) { }
        }));
        Assert.Equal(120, publisher.Sent.Count);
        Assert.Equal(120, publisher.Sent.Select(e => e.Id).Distinct().Count());
    }

    [Fact]
    public async Task An_unreachable_broker_leaves_the_event_waiting()
    {
        await SubmitAsync();
        await using var publisher = new RabbitMqPublisher(new Uri("amqp://guest:guest@localhost:1"));
        await Assert.ThrowsAnyAsync<Exception>(() => _outbox.RelayAsync(publisher, 100, default));
        Assert.Equal(1L, await PendingAsync());
    }

    [Fact]
    public async Task The_api_delivers_a_persistent_message_to_a_real_rabbitmq()
    {
        await using var api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b
            .UseSetting("ConnectionStrings:Engine", pg.ConnectionString)
            .UseSetting("ConnectionStrings:RabbitMq", Rabbit.ToString()));
        var service = api.Services.GetRequiredService<TransferService>();
        var submitted = await service.SubmitAsync(
            new(Guid.NewGuid(), await pg.AccountAsync(50m), await pg.AccountAsync(0m), 20m, "MXN"));

        for (var i = 0; i < 200 && await PendingAsync() > 0; i++) await Task.Delay(50);
        Assert.Equal(0, await PendingAsync());

        await using var connection = await new ConnectionFactory { Uri = Rabbit }.CreateConnectionAsync();
        await using var channel = await connection.CreateChannelAsync();
        // La cola puede traer mensajes de corridas anteriores: se busca el de esta transferencia.
        while (await channel.BasicGetAsync(RabbitMqPublisher.ProcessQueue, autoAck: true) is { } message)
        {
            var body = JsonDocument.Parse(message.Body).RootElement;
            if (body.GetProperty("transaction_id").GetGuid() != submitted.Transfer.Id) continue;

            Assert.True(message.BasicProperties.Persistent);
            Assert.Equal(OutboxEvent.Submitted, message.BasicProperties.Type);
            Assert.True(Guid.TryParse(message.BasicProperties.MessageId, out _));
            return;
        }
        Assert.Fail("El mensaje no llegó a RabbitMQ");
    }
}
