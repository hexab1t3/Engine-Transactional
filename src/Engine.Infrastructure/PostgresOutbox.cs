using System.Runtime.ExceptionServices;
using Engine.Application;
using Npgsql;

namespace Engine.Infrastructure;

/// <summary>
/// Entrega al menos una vez: si el proceso muere entre la confirmación del broker y el COMMIT, el evento se repite.
/// Quien lo recibe debe ignorar un <see cref="OutboxEvent.Id"/> que ya procesó.
/// </summary>
public sealed class PostgresOutbox(NpgsqlDataSource db, TimeProvider clock) : IOutbox
{
    public async Task<int> RelayAsync(IEventPublisher publisher, int batchSize, CancellationToken ct)
    {
        await using var connection = await db.OpenConnectionAsync(ct);
        await using var tx = await connection.BeginTransactionAsync(ct);

        // SKIP LOCKED evita que dos relevos publiquen lo mismo. Con varios relevos no se garantiza el orden global.
        var batch = new List<(long RowId, OutboxEvent Event)>();
        await using (var select = new NpgsqlCommand("""
            SELECT id, event_id, type, payload::text, occurred_at FROM outbox
            WHERE published_at IS NULL ORDER BY id LIMIT $1 FOR UPDATE SKIP LOCKED
            """, connection, tx))
        {
            select.Parameters.Add(new NpgsqlParameter { Value = batchSize });
            await using var reader = await select.ExecuteReaderAsync(ct);
            while (await reader.ReadAsync(ct))
                batch.Add((reader.GetInt64(0), new OutboxEvent(reader.GetGuid(1), reader.GetString(2),
                    reader.GetString(3), reader.GetFieldValue<DateTimeOffset>(4))));
        }

        var published = new List<long>();
        ExceptionDispatchInfo? failure = null;
        try
        {
            foreach (var (rowId, @event) in batch)
            {
                await publisher.PublishAsync(@event, ct);
                published.Add(rowId);
            }
        }
        catch (Exception e)
        {
            failure = ExceptionDispatchInfo.Capture(e);
        }

        if (published.Count > 0)
        {
            await using var update = new NpgsqlCommand(
                "UPDATE outbox SET published_at = $2 WHERE id = ANY($1)", connection, tx);
            update.Parameters.Add(new NpgsqlParameter { Value = published.ToArray() });
            update.Parameters.Add(new NpgsqlParameter { Value = clock.GetUtcNow() });
            // Sin el token: lo que el broker ya confirmó se marca aunque el proceso se esté apagando.
            await update.ExecuteNonQueryAsync(CancellationToken.None);
            await tx.CommitAsync(CancellationToken.None);
        }

        failure?.Throw();
        return published.Count;
    }
}
