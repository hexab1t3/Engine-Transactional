using Engine.Application;

namespace Engine.Api;

/// <summary>Procesa pendientes desde PostgreSQL. Solo se usa cuando no hay RabbitMQ; si lo hay, trabaja SettlementConsumer.</summary>
public sealed class SettlementWorker(TransferService service, ILogger<SettlementWorker> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                if (await service.SettleNextAsync(stoppingToken)) continue;
                await Task.Delay(TimeSpan.FromMilliseconds(100), stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
            catch (Exception e)
            {
                logger.LogError(e, "Falló la liquidación; se reintenta en un segundo");
                await Task.Delay(TimeSpan.FromSeconds(1), stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }
    }
}
