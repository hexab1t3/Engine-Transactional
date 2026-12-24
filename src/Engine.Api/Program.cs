using System.Text.Json;
using Engine.Api;
using Engine.Application;
using Engine.Domain;
using Engine.Infrastructure;
using Microsoft.AspNetCore.Mvc;
using Npgsql;

var builder = WebApplication.CreateBuilder(args);
builder.Services.ConfigureHttpJsonOptions(o =>
    o.SerializerOptions.PropertyNamingPolicy = JsonNamingPolicy.SnakeCaseLower);
builder.Services.AddSingleton(_ => NpgsqlDataSource.Create(
    builder.Configuration.GetConnectionString("Engine")
    ?? throw new InvalidOperationException("Falta la variable ConnectionStrings__Engine.")));
builder.Services.AddSingleton<PostgresTransferStore>();
builder.Services.AddSingleton<ITransferStore>(sp => sp.GetRequiredService<PostgresTransferStore>());
builder.Services.AddSingleton(TimeProvider.System);
builder.Services.AddSingleton<TransferService>();
builder.Services.AddHostedService<SettlementWorker>();
builder.Services.AddSingleton<IOutbox, PostgresOutbox>();
// Sin RabbitMQ configurado la API funciona igual: los eventos se quedan en el buzón de salida.
if (builder.Configuration.GetConnectionString("RabbitMq") is { Length: > 0 } rabbit)
{
    builder.Services.AddSingleton<IEventPublisher>(_ => new RabbitMqPublisher(new Uri(rabbit)));
    builder.Services.AddHostedService<OutboxRelay>();
}

var app = builder.Build();
await app.Services.GetRequiredService<PostgresTransferStore>().MigrateAsync();

app.MapPost("/v1/transactions", async (
    [FromHeader(Name = "X-Idempotency-Key")] Guid? key, TransactionRequest body, TransferService service,
    HttpResponse response, CancellationToken ct) =>
{
    if (key is null)
        return Results.Problem("Falta el encabezado X-Idempotency-Key.", statusCode: 400);
    try
    {
        var (transfer, replayed) = await service.SubmitAsync(
            new(key.Value, body.SourceAccountId, body.DestinationAccountId, body.Amount, body.Currency), ct);
        response.Headers["Idempotency-Replayed"] = replayed ? "true" : "false";
        return Results.Accepted($"/v1/transactions/{transfer.Id}", TransactionResponse.From(transfer));
    }
    catch (DomainException e)
    {
        return Results.Problem(e.Message, title: e.Code, statusCode: e.Code == "IDEMPOTENCY_CONFLICT" ? 409 : 400);
    }
});

app.MapGet("/v1/transactions/{id:guid}", async (Guid id, TransferService service, CancellationToken ct) =>
    await service.FindAsync(id, ct) is { } transfer
        ? Results.Ok(TransactionResponse.From(transfer))
        : Results.NotFound());

app.Run();

public sealed record TransactionRequest(Guid SourceAccountId, Guid DestinationAccountId, decimal Amount, string Currency);

public sealed record TransactionResponse(Guid TransactionId, Guid SourceAccountId, Guid DestinationAccountId,
    decimal Amount, string Currency, string Status, string? FailureReason, DateTimeOffset CreatedAt, DateTimeOffset UpdatedAt)
{
    public static TransactionResponse From(Transfer t) => new(t.Id, t.SourceAccountId, t.DestinationAccountId,
        t.Amount.Amount, t.Amount.Currency, t.Status.ToString().ToUpperInvariant(), t.FailureReason, t.CreatedAt, t.UpdatedAt);
}

public partial class Program;
