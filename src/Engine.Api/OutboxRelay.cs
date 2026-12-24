using Engine.Application;

namespace Engine.Api;

/// <summary>Lleva los eventos del buzón de salida al broker. Si el broker no responde, espera y reintenta.</summary>
public sealed class OutboxRelay(IOutbox outbox, IEventPublisher publisher, ILogger<OutboxRelay> logger) : BackgroundService
{
    private const int BatchSize = 100;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        while (!stoppingToken.IsCancellationRequested)
        {
            var wait = TimeSpan.Zero;
            try
            {
                if (await outbox.RelayAsync(publisher, BatchSize, stoppingToken) < BatchSize)
                    wait = TimeSpan.FromMilliseconds(200);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested) { }
            catch (Exception e)
            {
                logger.LogWarning(e, "No se pudo publicar; los eventos siguen guardados y se reintenta en 2 segundos");
                wait = TimeSpan.FromSeconds(2);
            }
            await Task.Delay(wait, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }
}
