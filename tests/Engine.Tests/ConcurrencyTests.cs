using Engine.Application;
using Engine.Domain;

namespace Engine.Tests;

public class ConcurrencyTests(PostgresFixture pg) : IClassFixture<PostgresFixture>
{
    private async Task DrainAsync(int workers) =>
        await Task.WhenAll(Enumerable.Range(0, workers).Select(async _ =>
        {
            while (await pg.Service.SettleNextAsync()) { }
        }));

    [Fact]
    public async Task Crossed_transfers_with_16_workers_keep_the_total_and_do_not_deadlock()
    {
        var ids = await Task.WhenAll(Enumerable.Range(0, 4).Select(_ => pg.AccountAsync(1000m)));
        var random = new Random(7);
        var commands = Enumerable.Range(0, 400).Select(_ =>
        {
            var from = random.Next(4);
            var to = (from + random.Next(1, 4)) % 4;
            return new SubmitTransferCommand(Guid.NewGuid(), ids[from], ids[to], random.Next(1, 40000) / 100m, "MXN");
        }).ToList();

        await Parallel.ForEachAsync(commands, new ParallelOptions { MaxDegreeOfParallelism = 16 },
            async (c, ct) => await pg.Service.SubmitAsync(c, ct));
        await DrainAsync(16);

        Assert.Equal(4000m, await pg.ScalarAsync<decimal>("SELECT sum(balance) FROM accounts WHERE id = ANY($1)", ids));
        Assert.Equal(0m, await pg.ScalarAsync<decimal>("SELECT sum(amount) FROM ledger_entries"));
        Assert.Equal(0L, await pg.ScalarAsync<long>("SELECT count(*) FROM transfers WHERE status = 'Pending'"));
        // El saldo de cada cuenta se puede reconstruir desde el libro mayor.
        Assert.Equal(0L, await pg.ScalarAsync<long>("""
            SELECT count(*) FROM accounts a WHERE id = ANY($1) AND balance <>
              1000 + (SELECT coalesce(sum(amount), 0) FROM ledger_entries l WHERE l.account_id = a.id)
            """, ids));
    }

    [Fact]
    public async Task Fifty_debits_race_for_a_balance_that_covers_ten()
    {
        var (from, to) = (await pg.AccountAsync(100m), await pg.AccountAsync(0m));
        for (var i = 0; i < 50; i++)
            await pg.Service.SubmitAsync(new(Guid.NewGuid(), from, to, 10m, "MXN"));
        await DrainAsync(12);

        Assert.Equal(10L, await pg.ScalarAsync<long>(
            "SELECT count(*) FROM transfers WHERE source_account_id = $1 AND status = 'Completed'", from));
        Assert.Equal(40L, await pg.ScalarAsync<long>(
            "SELECT count(*) FROM transfers WHERE source_account_id = $1 AND failure_reason = 'INSUFFICIENT_FUNDS'", from));
        Assert.Equal(0m, await pg.ScalarAsync<decimal>("SELECT balance FROM accounts WHERE id = $1", from));
    }

    [Fact]
    public async Task Same_key_sent_20_times_at_once_creates_one_transfer()
    {
        var (from, to, key) = (await pg.AccountAsync(100m), await pg.AccountAsync(0m), Guid.NewGuid());
        var results = await Task.WhenAll(Enumerable.Range(0, 20)
            .Select(_ => pg.Service.SubmitAsync(new(key, from, to, 25m, "MXN"))));

        Assert.Single(results.Select(r => r.Transfer.Id).Distinct());
        Assert.Single(results, r => !r.Replayed);
        await DrainAsync(4);
        Assert.Equal(75m, await pg.ScalarAsync<decimal>("SELECT balance FROM accounts WHERE id = $1", from));
    }

    [Fact]
    public async Task Same_key_with_other_amount_is_a_conflict()
    {
        var (from, to, key) = (await pg.AccountAsync(1m), await pg.AccountAsync(0m), Guid.NewGuid());
        await pg.Service.SubmitAsync(new(key, from, to, 0.5m, "MXN"));
        Assert.True((await pg.Service.SubmitAsync(new(key, from, to, 0.50m, "mxn"))).Replayed);
        var e = await Assert.ThrowsAsync<DomainException>(() => pg.Service.SubmitAsync(new(key, from, to, 0.6m, "MXN")));
        Assert.Equal("IDEMPOTENCY_CONFLICT", e.Code);
    }
}
