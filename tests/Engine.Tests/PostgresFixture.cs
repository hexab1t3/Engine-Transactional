using Engine.Application;
using Engine.Infrastructure;
using Npgsql;

namespace Engine.Tests;

/// <summary>Crea una base temporal en un PostgreSQL real. Define ENGINE_TEST_PG para apuntar a otro servidor.</summary>
public sealed class PostgresFixture : IAsyncLifetime
{
    private static readonly string Server = Environment.GetEnvironmentVariable("ENGINE_TEST_PG")
        ?? "Host=localhost;Username=postgres;Password=postgres";
    private readonly string _database = $"engine_test_{Guid.NewGuid():N}";

    public string ConnectionString => $"{Server};Database={_database};Maximum Pool Size=40";
    public NpgsqlDataSource Db { get; private set; } = null!;
    public PostgresTransferStore Store { get; private set; } = null!;
    public TransferService Service { get; private set; } = null!;

    public async Task InitializeAsync()
    {
        await AdminAsync($"CREATE DATABASE {_database}");
        Db = NpgsqlDataSource.Create(ConnectionString);
        Store = new PostgresTransferStore(Db);
        Service = new TransferService(Store, TimeProvider.System);
        await Store.MigrateAsync();
    }

    public async Task DisposeAsync()
    {
        await Db.DisposeAsync();
        await AdminAsync($"DROP DATABASE {_database} WITH (FORCE)");
    }

    public async Task<Guid> AccountAsync(decimal balance)
    {
        var id = Guid.NewGuid();
        await using var c = Db.CreateCommand("INSERT INTO accounts (id, currency, balance) VALUES ($1, 'MXN', $2)");
        c.Parameters.Add(new() { Value = id });
        c.Parameters.Add(new() { Value = balance });
        await c.ExecuteNonQueryAsync();
        return id;
    }

    public async Task<T> ScalarAsync<T>(string sql, params object[] args)
    {
        await using var c = Db.CreateCommand(sql);
        foreach (var a in args) c.Parameters.Add(new() { Value = a });
        return (T)(await c.ExecuteScalarAsync())!;
    }

    private static async Task AdminAsync(string sql)
    {
        await using var db = NpgsqlDataSource.Create($"{Server};Database=postgres;Pooling=false");
        await using var c = db.CreateCommand(sql);
        await c.ExecuteNonQueryAsync();
    }
}
