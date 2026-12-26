using System.Text.Json;
using Engine.Application;
using Engine.Infrastructure;

namespace Engine.Api;

/// <summary>
/// Liquida las transferencias que llegan por RabbitMQ. Un mensaje repetido no mueve dinero: lo que decide es el
/// estado de la transferencia en PostgreSQL, no una lista de mensajes vistos.
/// </summary>
public sealed class SettlementConsumer(TransferService service, RabbitMqConsumer consumer,
    ILogger<SettlementConsumer> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await consumer.RunAsync(HandleAsync, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
            catch (Exception e)
            {
                logger.LogWarning(e, "Sin conexión con RabbitMQ; se reintenta en 2 segundos");
                await Task.Delay(TimeSpan.FromSeconds(2), stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }

    public async Task<Delivery> HandleAsync(ReceivedMessage message, CancellationToken ct)
    {
        if (TransactionId(message.Body) is not { } id)
        {
            logger.LogError("Se descartó el mensaje {MessageId}: no trae un transaction_id válido", message.MessageId);
            return Delivery.Discard;
        }

        try
        {
            switch (await service.SettleAsync(id, ct))
            {
                case SettleOutcome.NotFound:
                    // El evento se guarda junto con la transferencia, así que esperar no la va a hacer aparecer.
                    logger.LogError("Se descartó el mensaje {MessageId}: no existe la transferencia {Id}", message.MessageId, id);
                    return Delivery.Discard;
                case SettleOutcome.AlreadySettled:
                    logger.LogInformation("Mensaje repetido {MessageId}: {Id} ya estaba liquidada", message.MessageId, id);
                    return Delivery.Done;
                default:
                    return Delivery.Done;
            }
        }
        catch (Exception e) when (!ct.IsCancellationRequested)
        {
            logger.LogError(e, "Falló la liquidación de {Id}; intento {Attempt}", id, message.Attempt);
            return Delivery.Retry;
        }
    }

    private static Guid? TransactionId(ReadOnlyMemory<byte> body)
    {
        try
        {
            using var json = JsonDocument.Parse(body);
            return json.RootElement.ValueKind == JsonValueKind.Object
                && json.RootElement.TryGetProperty("transaction_id", out var value)
                && value.ValueKind == JsonValueKind.String && value.TryGetGuid(out var id) ? id : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }
}
