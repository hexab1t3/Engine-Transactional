using Engine.Application;
using Engine.Domain;
using Npgsql;

namespace Engine.Infrastructure;

public sealed class PostgresTransferStore(NpgsqlDataSource db) : ITransferStore
{
    private const string Columns =
        "id, source_account_id, destination_account_id, amount, currency, created_at, status, failure_reason, updated_at";

    public async Task MigrateAsync(CancellationToken ct = default)
    {
        await using var stream = typeof(PostgresTransferStore).Assembly.GetManifestResourceStream("schema.sql")!;
        using var reader = new StreamReader(stream);
        await using var command = db.CreateCommand(await reader.ReadToEndAsync(ct));
        await command.ExecuteNonQueryAsync(ct);
    }

    public async Task<SubmitResult> SubmitAsync(Transfer t, Guid key, string hash, CancellationToken ct)
    {
        // La restricción UNIQUE decide quién gana cuando llegan dos reintentos al mismo tiempo.
        // Es una sola instrucción: la transferencia y su evento se guardan juntos, y un reintento no crea ninguno.
        var submitted = OutboxEvent.From(t);
        await using var insert = db.CreateCommand("""
            WITH created AS (
                INSERT INTO transfers (id, idempotency_key, request_hash, source_account_id, destination_account_id,
                                       amount, currency, status, created_at, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, 'Pending', $8, $8)
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING created_at)
            INSERT INTO outbox (event_id, type, payload, occurred_at)
            SELECT $9, $10, $11::jsonb, created_at FROM created
            """);
        foreach (var value in new object[]
                 {
                     t.Id, key, hash, t.SourceAccountId, t.DestinationAccountId, t.Amount.Amount, t.Amount.Currency,
                     t.CreatedAt, submitted.Id, submitted.Type, submitted.Payload
                 })
            insert.Parameters.Add(new NpgsqlParameter { Value = value });

        if (await insert.ExecuteNonQueryAsync(ct) == 1)
            return new SubmitResult(t, Replayed: false);

        await using var select = db.CreateCommand(
            $"SELECT {Columns}, request_hash FROM transfers WHERE idempotency_key = $1");
        select.Parameters.Add(new NpgsqlParameter { Value = key });
        await using var reader = await select.ExecuteReaderAsync(ct);
        await reader.ReadAsync(ct);
        if (reader.GetString(9) != hash)
            throw new DomainException("IDEMPOTENCY_CONFLICT", "La llave de idempotencia ya se usó con otro contenido.");
        return new SubmitResult(Map(reader), Replayed: true);
    }

    public async Task<Transfer?> FindAsync(Guid id, CancellationToken ct)
    {
        await using var command = db.CreateCommand($"SELECT {Columns} FROM transfers WHERE id = $1");
        command.Parameters.Add(new NpgsqlParameter { Value = id });
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? Map(reader) : null;
    }

    // SKIP LOCKED permite tener varios workers sin que dos tomen la misma transferencia.
    public Task<Transfer?> SettleNextAsync(Func<Transfer, Account?, Account?, bool> settle, CancellationToken ct) =>
        SettleAsync("status = 'Pending' ORDER BY created_at LIMIT 1 FOR UPDATE SKIP LOCKED", [], settle, ct);

    // Sin SKIP LOCKED: el segundo de dos mensajes iguales espera al primero y luego ya no la encuentra pendiente.
    public Task<Transfer?> SettleAsync(Guid id, Func<Transfer, Account?, Account?, bool> settle, CancellationToken ct) =>
        SettleAsync("id = $1 AND status = 'Pending' FOR UPDATE", [id], settle, ct);

    private async Task<Transfer?> SettleAsync(string claim, object[] claimArgs,
        Func<Transfer, Account?, Account?, bool> settle, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);

        var transfer = await ClaimAsync(connection, tx, claim, claimArgs, ct);
        if (transfer is null) return null;

        var accounts = await LockAccountsAsync(connection, tx, transfer, ct);
        var source = accounts.GetValueOrDefault(transfer.SourceAccountId);
        var destination = accounts.GetValueOrDefault(transfer.DestinationAccountId);

        if (settle(transfer, source, destination))
        {
            await PostAsync(connection, tx, transfer, source!, -transfer.Amount.Amount, ct);
            await PostAsync(connection, tx, transfer, destination!, transfer.Amount.Amount, ct);
        }

        await ExecuteAsync(connection, tx,
            "UPDATE transfers SET status = $2, failure_reason = $3, updated_at = $4 WHERE id = $1", ct,
            transfer.Id, transfer.Status.ToString(), (object?)transfer.FailureReason ?? DBNull.Value, transfer.UpdatedAt);
        var settled = OutboxEvent.From(transfer);
        await ExecuteAsync(connection, tx,
            "INSERT INTO outbox (event_id, type, payload, occurred_at) VALUES ($1, $2, $3::jsonb, $4)", ct,
            settled.Id, settled.Type, settled.Payload, settled.OccurredAt);
        await tx.CommitAsync(ct);
        return transfer;
    }

    private static async Task<Transfer?> ClaimAsync(NpgsqlConnection c, NpgsqlTransaction tx, string claim,
        object[] args, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand($"SELECT {Columns} FROM transfers WHERE {claim}", c, tx);
        foreach (var arg in args) command.Parameters.Add(new NpgsqlParameter { Value = arg });
        await using var reader = await command.ExecuteReaderAsync(ct);
        return await reader.ReadAsync(ct) ? Map(reader) : null;
    }

    // ORDER BY id: todos los workers bloquean en el mismo orden, así A→B y B→A no se traban entre sí.
    private static async Task<Dictionary<Guid, Account>> LockAccountsAsync(
        NpgsqlConnection c, NpgsqlTransaction tx, Transfer t, CancellationToken ct)
    {
        await using var command = new NpgsqlCommand(
            "SELECT id, balance, currency FROM accounts WHERE id = ANY($1) ORDER BY id FOR UPDATE", c, tx);
        command.Parameters.Add(new NpgsqlParameter { Value = new[] { t.SourceAccountId, t.DestinationAccountId } });
        var accounts = new Dictionary<Guid, Account>();
        await using var reader = await command.ExecuteReaderAsync(ct);
        while (await reader.ReadAsync(ct))
            accounts[reader.GetGuid(0)] =
                new Account(reader.GetGuid(0), new Money(reader.GetDecimal(1), reader.GetString(2)));
        return accounts;
    }

    private static async Task PostAsync(NpgsqlConnection c, NpgsqlTransaction tx, Transfer t, Account account,
        decimal signedAmount, CancellationToken ct)
    {
        await ExecuteAsync(c, tx, "UPDATE accounts SET balance = $2 WHERE id = $1", ct,
            account.Id, account.Balance.Amount);
        await ExecuteAsync(c, tx,
            "INSERT INTO ledger_entries (transfer_id, account_id, amount, created_at) VALUES ($1, $2, $3, $4)", ct,
            t.Id, account.Id, signedAmount, t.UpdatedAt);
    }

    private static async Task ExecuteAsync(NpgsqlConnection c, NpgsqlTransaction tx, string sql, CancellationToken ct,
        params object[] values)
    {
        await using var command = new NpgsqlCommand(sql, c, tx);
        foreach (var value in values) command.Parameters.Add(new NpgsqlParameter { Value = value });
        await command.ExecuteNonQueryAsync(ct);
    }

    private static Transfer Map(NpgsqlDataReader r) => new(
        r.GetGuid(0), r.GetGuid(1), r.GetGuid(2), new Money(r.GetDecimal(3), r.GetString(4)),
        r.GetFieldValue<DateTimeOffset>(5), Enum.Parse<TransferStatus>(r.GetString(6)),
        r.IsDBNull(7) ? null : r.GetString(7), r.GetFieldValue<DateTimeOffset>(8));
}
