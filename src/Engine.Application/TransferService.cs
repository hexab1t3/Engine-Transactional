using System.Globalization;
using System.Security.Cryptography;
using System.Text;
using Engine.Domain;

namespace Engine.Application;

public sealed record SubmitTransferCommand(
    Guid IdempotencyKey, Guid SourceAccountId, Guid DestinationAccountId, decimal Amount, string Currency);

public sealed class TransferService(ITransferStore store, TimeProvider clock)
{
    public Task<SubmitResult> SubmitAsync(SubmitTransferCommand command, CancellationToken ct = default)
    {
        var money = new Money(command.Amount, command.Currency);
        var transfer = new Transfer(Guid.CreateVersion7(), command.SourceAccountId, command.DestinationAccountId,
            money, clock.GetUtcNow());
        return store.SubmitAsync(transfer, command.IdempotencyKey, Hash(transfer), ct);
    }

    public Task<Transfer?> FindAsync(Guid id, CancellationToken ct = default) => store.FindAsync(id, ct);

    /// <summary>Procesa una transferencia pendiente. False cuando la cola está vacía.</summary>
    public async Task<bool> SettleNextAsync(CancellationToken ct = default) =>
        await store.SettleNextAsync(Settle, ct) is not null;

    /// <summary>Liquida una transferencia. Llamarla otra vez con el mismo id no mueve dinero de nuevo.</summary>
    public async Task<SettleOutcome> SettleAsync(Guid id, CancellationToken ct = default)
    {
        if (await store.SettleAsync(id, Settle, ct) is not null) return SettleOutcome.Settled;
        return await store.FindAsync(id, ct) is null ? SettleOutcome.NotFound : SettleOutcome.AlreadySettled;
    }

    private bool Settle(Transfer t, Account? source, Account? destination) =>
        t.Settle(source, destination, clock.GetUtcNow());

    // 10, 10.0 y 10.00 son la misma petición, por eso el monto se normaliza a dos decimales.
    private static string Hash(Transfer t)
    {
        var amount = t.Amount.Amount.ToString("F2", CultureInfo.InvariantCulture);
        var canonical = $"{t.SourceAccountId:N}|{t.DestinationAccountId:N}|{amount}|{t.Amount.Currency}";
        return Convert.ToHexString(SHA256.HashData(Encoding.UTF8.GetBytes(canonical)));
    }
}
