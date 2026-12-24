using System.Text.Json;
using Engine.Domain;

namespace Engine.Application;

/// <summary>Hecho que otros sistemas pueden escuchar. Id no cambia si el evento se publica más de una vez.</summary>
public sealed record OutboxEvent(Guid Id, string Type, string Payload, DateTimeOffset OccurredAt)
{
    public const string Submitted = "transfer.submitted";
    public const string Completed = "transfer.completed";
    public const string Failed = "transfer.failed";

    private static readonly JsonSerializerOptions Json = new() { PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower };

    public static OutboxEvent From(Transfer t) => new(
        Guid.CreateVersion7(),
        t.Status switch
        {
            TransferStatus.Pending => Submitted,
            TransferStatus.Completed => Completed,
            _ => Failed
        },
        JsonSerializer.Serialize(new
        {
            TransactionId = t.Id, t.SourceAccountId, t.DestinationAccountId,
            t.Amount.Amount, t.Amount.Currency, t.FailureReason
        }, Json),
        t.UpdatedAt);
}

public interface IEventPublisher
{
    /// <summary>Termina solo cuando el broker confirmó que guardó el evento; si no, lanza una excepción.</summary>
    Task PublishAsync(OutboxEvent @event, CancellationToken ct);
}

public interface IOutbox
{
    /// <summary>
    /// Toma hasta <paramref name="batchSize"/> eventos sin publicar, los entrega en orden y marca los confirmados.
    /// Si uno falla, los anteriores quedan marcados y la excepción se propaga.
    /// </summary>
    Task<int> RelayAsync(IEventPublisher publisher, int batchSize, CancellationToken ct);
}
