namespace Engine.Domain;

public enum TransferStatus { Pending, Completed, Failed }

/// <summary>Transferencia entre dos cuentas. Solo puede salir de Pending una vez.</summary>
public sealed class Transfer
{
    public Guid Id { get; }
    public Guid SourceAccountId { get; }
    public Guid DestinationAccountId { get; }
    public Money Amount { get; }
    public TransferStatus Status { get; private set; }
    public string? FailureReason { get; private set; }
    public DateTimeOffset CreatedAt { get; }
    public DateTimeOffset UpdatedAt { get; private set; }

    public Transfer(Guid id, Guid source, Guid destination, Money amount, DateTimeOffset createdAt,
        TransferStatus status = TransferStatus.Pending, string? failureReason = null, DateTimeOffset? updatedAt = null)
    {
        if (source == destination)
            throw new DomainException("SAME_ACCOUNT", "La cuenta origen y la destino deben ser distintas.");
        if (amount.Amount <= 0)
            throw new DomainException("INVALID_AMOUNT", "El monto debe ser mayor a cero.");

        (Id, SourceAccountId, DestinationAccountId, Amount) = (id, source, destination, amount);
        (Status, FailureReason, CreatedAt, UpdatedAt) = (status, failureReason, createdAt, updatedAt ?? createdAt);
    }

    /// <summary>Aplica la transferencia sobre las cuentas ya bloqueadas. Devuelve true si movió dinero.</summary>
    public bool Settle(Account? source, Account? destination, DateTimeOffset now)
    {
        if (Status != TransferStatus.Pending)
            throw new DomainException("ALREADY_SETTLED", $"La transferencia ya está en estado {Status}.");

        var failure = (source, destination) switch
        {
            (null, _) or (_, null) => "ACCOUNT_NOT_FOUND",
            var (s, d) when s.Balance.Currency != Amount.Currency || d.Balance.Currency != Amount.Currency => "CURRENCY_MISMATCH",
            var (s, _) when !s.CanDebit(Amount) => "INSUFFICIENT_FUNDS",
            _ => null
        };

        UpdatedAt = now;
        if (failure is not null)
        {
            (Status, FailureReason) = (TransferStatus.Failed, failure);
            return false;
        }

        source!.Debit(Amount);
        destination!.Credit(Amount);
        Status = TransferStatus.Completed;
        return true;
    }
}
