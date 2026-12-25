using Engine.Domain;

namespace Engine.Application;

public sealed record SubmitResult(Transfer Transfer, bool Replayed);

public enum SettleOutcome { Settled, AlreadySettled, NotFound }

public interface ITransferStore
{
    /// <summary>
    /// Guarda la transferencia si la llave es nueva; si ya existe devuelve la original.
    /// Lanza IDEMPOTENCY_CONFLICT cuando la misma llave llega con otro contenido.
    /// </summary>
    Task<SubmitResult> SubmitAsync(Transfer transfer, Guid idempotencyKey, string requestHash, CancellationToken ct);

    Task<Transfer?> FindAsync(Guid id, CancellationToken ct);

    /// <summary>
    /// Toma una transferencia pendiente, bloquea sus cuentas y ejecuta <paramref name="settle"/> en una sola
    /// transacción. Devuelve la transferencia procesada, o null si no hay trabajo.
    /// </summary>
    Task<Transfer?> SettleNextAsync(Func<Transfer, Account?, Account?, bool> settle, CancellationToken ct);

    /// <summary>
    /// Igual que <see cref="SettleNextAsync"/>, pero con una transferencia concreta. Si otro proceso la tiene
    /// bloqueada, espera a que termine. Devuelve null si no existe o si ya no está pendiente.
    /// </summary>
    Task<Transfer?> SettleAsync(Guid id, Func<Transfer, Account?, Account?, bool> settle, CancellationToken ct);
}
