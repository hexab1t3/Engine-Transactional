using System.Net;
using System.Net.Http.Json;
using System.Text.Json;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Mvc.Testing;

namespace Engine.Tests;

public class ApiTests(PostgresFixture pg) : IClassFixture<PostgresFixture>
{
    private HttpClient Client() => new WebApplicationFactory<Program>()
        .WithWebHostBuilder(b => b.UseSetting("ConnectionStrings:Engine", pg.ConnectionString)).CreateClient();

    private static HttpRequestMessage Post(object body, Guid? key)
    {
        var request = new HttpRequestMessage(HttpMethod.Post, "/v1/transactions") { Content = JsonContent.Create(body) };
        if (key is not null) request.Headers.Add("X-Idempotency-Key", key.ToString());
        return request;
    }

    [Fact]
    public async Task Accepts_then_completes_and_replays()
    {
        using var client = Client();
        var body = new
        {
            source_account_id = await pg.AccountAsync(50m), destination_account_id = await pg.AccountAsync(0m),
            amount = 12.34m, currency = "MXN"
        };
        var key = Guid.NewGuid();
        var response = await client.SendAsync(Post(body, key));
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);

        var status = "PENDING";
        for (var i = 0; i < 100 && status == "PENDING"; i++)
        {
            await Task.Delay(50);
            var json = await client.GetFromJsonAsync<JsonElement>(response.Headers.Location);
            status = json.GetProperty("status").GetString()!;
        }
        Assert.Equal("COMPLETED", status);

        var replay = await client.SendAsync(Post(body, key));
        Assert.Equal("true", replay.Headers.GetValues("Idempotency-Replayed").Single());
        Assert.Equal(response.Headers.Location, replay.Headers.Location);
    }

    [Fact]
    public async Task Rejects_missing_key_bad_amount_and_unknown_id()
    {
        using var client = Client();
        var body = new { source_account_id = Guid.NewGuid(), destination_account_id = Guid.NewGuid(), amount = -1, currency = "MXN" };
        Assert.Equal(HttpStatusCode.BadRequest, (await client.SendAsync(Post(body, null))).StatusCode);
        Assert.Equal(HttpStatusCode.BadRequest, (await client.SendAsync(Post(body, Guid.NewGuid()))).StatusCode);
        Assert.Equal(HttpStatusCode.NotFound, (await client.GetAsync($"/v1/transactions/{Guid.NewGuid()}")).StatusCode);
    }
}
