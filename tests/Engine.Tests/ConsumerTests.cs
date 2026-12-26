using System.Collections.Concurrent;
using Engine.Api;
using Engine.Application;
using Engine.Domain;
using Engine.Infrastructure;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;

namespace Engine.Tests;

public class ConsumerTests(PostgresFixture pg) : IClassFixture<PostgresFixture>, IAsyncLifetime
{
    private static readonly TimeSpan Timeout = TimeSpan.FromSeconds(20);
    private readonly RabbitQueue _rabbit = new();
    private RabbitMqPublisher _publisher = null!;

    public Task InitializeAsync()
    {
        _publisher = new RabbitMqPublisher(_rabbit.Options);
        return Task.CompletedTask;
    }

    public async Task DisposeAsync()
    {
        await _publisher.DisposeAsync();
        await _rabbit.DisposeAsync();
    }

    private SettlementConsumer Settlement() =>
        new(pg.Service, new RabbitMqConsumer(_rabbit.Options), NullLogger<SettlementConsumer>.Instance);

    private async Task<Transfer> SubmitAsync(decimal balance = 100m) =>
        (await pg.Service.SubmitAsync(new(Guid.NewGuid(), await pg.AccountAsync(balance), await pg.AccountAsync(0m), 10m, "MXN")))
        .Transfer;

    private Task<decimal> BalanceAsync(Guid account) =>
        pg.ScalarAsync<decimal>("SELECT balance FROM accounts WHERE id = $1", account);

    private async Task AssertMovedOnceAsync(Transfer t)
    {
        Assert.Equal(90m, await BalanceAsync(t.SourceAccountId));
        Assert.Equal(10m, await BalanceAsync(t.DestinationAccountId));
        Assert.Equal(2L, await pg.ScalarAsync<long>("SELECT count(*) FROM ledger_entries WHERE transfer_id = $1", t.Id));
        Assert.Equal(1L, await pg.ScalarAsync<long>(
            "SELECT count(*) FROM outbox WHERE type = $1 AND payload->>'transaction_id' = $2",
            OutboxEvent.Completed, t.Id.ToString()));
    }

    /// <summary>Consume hasta juntar <paramref name="count"/> resultados y se detiene.</summary>
    private async Task<List<(ReceivedMessage Message, Delivery Result)>> ConsumeAsync(int count,
        Func<ReceivedMessage, CancellationToken, Task<Delivery>> handle)
    {
        var seen = new ConcurrentQueue<(ReceivedMessage, Delivery)>();
        var enough = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var stop = new CancellationTokenSource();
        var running = new RabbitMqConsumer(_rabbit.Options).RunAsync(async (message, ct) =>
        {
            var result = await handle(message, ct);
            seen.Enqueue((message with { Body = default }, result));
            if (seen.Count >= count) enough.TrySetResult();
            return result;
        }, stop.Token);
        await Task.WhenAny(enough.Task, running).WaitAsync(Timeout);
        await Task.Delay(200); // deja salir las últimas confirmaciones, o detecta mensajes de más
        await stop.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => running);
        return [.. seen];
    }

    [Fact]
    public async Task The_same_message_delivered_ten_times_moves_the_money_once()
    {
        var transfer = await SubmitAsync();
        var @event = OutboxEvent.From(transfer);
        for (var i = 0; i < 10; i++) await _publisher.PublishAsync(@event, default);

        var seen = await ConsumeAsync(10, Settlement().HandleAsync);

        Assert.Equal(10, seen.Count);
        Assert.All(seen, s => Assert.Equal((@event.Id.ToString(), Delivery.Done), (s.Message.MessageId, s.Result)));
        await AssertMovedOnceAsync(transfer);
        Assert.Equal(0u, await _rabbit.ReadyAsync());
    }

    [Fact]
    public async Task A_consumer_that_dies_before_confirming_does_not_charge_twice()
    {
        var transfer = await SubmitAsync();
        await _publisher.PublishAsync(OutboxEvent.From(transfer), default);

        // El primero liquida, pero se cae antes de avisarle a RabbitMQ.
        var settled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var crash = new CancellationTokenSource();
        var first = new RabbitMqConsumer(_rabbit.Options).RunAsync(async (message, ct) =>
        {
            await Settlement().HandleAsync(message, ct);
            settled.TrySetResult();
            await Task.Delay(System.Threading.Timeout.Infinite, ct);
            return Delivery.Done;
        }, crash.Token);
        await settled.Task.WaitAsync(Timeout);
        await crash.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => first);

        var again = Assert.Single(await ConsumeAsync(1, Settlement().HandleAsync));
        Assert.True(again.Message.Redelivered);
        Assert.Equal(Delivery.Done, again.Result);
        await AssertMovedOnceAsync(transfer);
    }

    [Fact]
    public async Task Settles_the_transfer_of_the_message_and_not_the_oldest_one()
    {
        var older = await SubmitAsync();
        var newer = await SubmitAsync();
        await _publisher.PublishAsync(OutboxEvent.From(newer), default);
        await ConsumeAsync(1, Settlement().HandleAsync);

        await AssertMovedOnceAsync(newer);
        Assert.Equal(TransferStatus.Pending, (await pg.Service.FindAsync(older.Id))!.Status);
    }

    [Fact]
    public async Task A_temporary_failure_returns_the_message_to_the_queue()
    {
        var transfer = await SubmitAsync();
        await _publisher.PublishAsync(OutboxEvent.From(transfer), default);

        var attempts = 0;
        var seen = await ConsumeAsync(2, (message, ct) => Interlocked.Increment(ref attempts) == 1
            ? Task.FromResult(Delivery.Retry)
            : Settlement().HandleAsync(message, ct));

        Assert.Equal([Delivery.Retry, Delivery.Done], seen.Select(s => s.Result));
        Assert.Equal([1, 2], seen.Select(s => s.Message.Attempt));
        Assert.All(seen, s => Assert.NotNull(s.Message.MessageId));
        await AssertMovedOnceAsync(transfer);
        Assert.Null(await _rabbit.GetDeadAsync());
    }

    [Fact]
    public async Task Each_retry_waits_longer_and_then_the_message_is_set_aside()
    {
        var @event = OutboxEvent.From(await SubmitAsync());
        await _publisher.PublishAsync(@event, default);

        var times = new ConcurrentQueue<long>();
        var seen = await ConsumeAsync(3, (_, _) =>
        {
            times.Enqueue(Environment.TickCount64);
            return Task.FromResult(Delivery.Retry);
        });

        Assert.Equal([1, 2, 3], seen.Select(s => s.Message.Attempt));
        var t = times.ToArray();
        Assert.True(t[1] - t[0] >= 90 && t[2] - t[1] >= 390, $"esperó {t[1] - t[0]} y {t[2] - t[1]} ms");

        var dead = await _rabbit.GetDeadAsync();
        Assert.Equal(@event.Id.ToString(), dead!.BasicProperties.MessageId);
        Assert.Equal("retries-exhausted", ReasonOf(dead));
        Assert.Equal(@event.Payload, System.Text.Encoding.UTF8.GetString(dead.Body.Span));
        Assert.Null(await _rabbit.GetDeadAsync());
        Assert.Equal(0u, await _rabbit.ReadyAsync());
    }

    [Fact]
    public async Task A_message_waiting_for_its_retry_does_not_hold_the_others()
    {
        var stuck = OutboxEvent.From(await SubmitAsync());
        await _publisher.PublishAsync(stuck, default);
        var healthy = new List<Transfer>();
        for (var i = 0; i < 20; i++)
        {
            healthy.Add(await SubmitAsync());
            await _publisher.PublishAsync(OutboxEvent.From(healthy[^1]), default);
        }

        var seen = await ConsumeAsync(23, (message, ct) => message.MessageId == stuck.Id.ToString()
            ? Task.FromResult(Delivery.Retry)
            : Settlement().HandleAsync(message, ct));

        // Las 20 sanas terminan antes del último intento de la atorada.
        Assert.Equal((stuck.Id.ToString(), 3), (seen[^1].Message.MessageId, seen[^1].Message.Attempt));
        foreach (var transfer in healthy) await AssertMovedOnceAsync(transfer);
    }

    private static string ReasonOf(RabbitMQ.Client.BasicGetResult message) =>
        System.Text.Encoding.UTF8.GetString((byte[])message.BasicProperties.Headers![RabbitMqConsumer.ReasonHeader]!);

    [Theory]
    [InlineData("esto no es json")]
    [InlineData("[]")]
    [InlineData("""{"transaction_id": 7}""")]
    [InlineData("""{"transaction_id": "0198f000-0000-7000-8000-000000000000"}""")]
    public async Task A_message_that_can_never_be_settled_does_not_block_the_queue(string body)
    {
        await _publisher.PublishAsync(
            new OutboxEvent(Guid.NewGuid(), OutboxEvent.Submitted, body, DateTimeOffset.UtcNow), default);
        var seen = Assert.Single(await ConsumeAsync(1, Settlement().HandleAsync));
        Assert.Equal((Delivery.Discard, 1), (seen.Result, seen.Message.Attempt));
        Assert.Equal(0u, await _rabbit.ReadyAsync());
        var dead = await _rabbit.GetDeadAsync();
        Assert.Equal((body, "discarded"), (System.Text.Encoding.UTF8.GetString(dead!.Body.Span), ReasonOf(dead)));
    }

    [Fact]
    public async Task A_database_failure_asks_for_a_retry()
    {
        await using var dead = Npgsql.NpgsqlDataSource.Create("Host=localhost;Port=1;Username=x;Database=x;Timeout=2");
        var settlement = new SettlementConsumer(new TransferService(new PostgresTransferStore(dead), TimeProvider.System),
            new RabbitMqConsumer(_rabbit.Options), NullLogger<SettlementConsumer>.Instance);
        var body = System.Text.Encoding.UTF8.GetBytes($$"""{"transaction_id": "{{Guid.NewGuid()}}"}""");
        Assert.Equal(Delivery.Retry, await settlement.HandleAsync(new("m", body, false), default));
    }

    [Fact]
    public async Task With_rabbitmq_the_api_settles_every_transfer_through_the_queue()
    {
        await using var api = new WebApplicationFactory<Program>().WithWebHostBuilder(b => b
            .UseSetting("ConnectionStrings:Engine", pg.ConnectionString)
            .UseSetting("ConnectionStrings:RabbitMq", _rabbit.Options.Uri.ToString())
            .UseSetting("RabbitMq:Exchange", _rabbit.Options.Exchange)
            .UseSetting("RabbitMq:ProcessQueue", _rabbit.Options.ProcessQueue)
            .UseSetting("RabbitMq:DeadLetterQueue", _rabbit.Options.DeadLetterQueue));
        _ = api.Services;
        Assert.DoesNotContain(api.Services.GetServices<Microsoft.Extensions.Hosting.IHostedService>(), s => s is SettlementWorker);

        var transfers = new List<Transfer>();
        for (var i = 0; i < 50; i++) transfers.Add(await SubmitAsync());
        var ids = transfers.Select(t => t.Id).ToArray();
        for (var i = 0; i < 400 && await PendingAsync() > 0; i++) await Task.Delay(50);

        Assert.Equal(0, await PendingAsync());
        foreach (var transfer in transfers) await AssertMovedOnceAsync(transfer);

        Task<long> PendingAsync() =>
            pg.ScalarAsync<long>("SELECT count(*) FROM transfers WHERE status = 'Pending' AND id = ANY($1)", ids);
    }
}
