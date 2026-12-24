using Engine.Domain;

namespace Engine.Tests;

public class DomainTests
{
    private static readonly DateTimeOffset Now = new(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static Account Acc(decimal balance, string currency = "MXN") => new(Guid.NewGuid(), new(balance, currency));
    private static Transfer Move(Account a, Account b, decimal amount) =>
        new(Guid.NewGuid(), a.Id, b.Id, new(amount, "MXN"), Now);

    [Fact]
    public void Settle_moves_exact_cents()
    {
        var (a, b) = (Acc(0.30m), Acc(0m));
        Assert.True(Move(a, b, 0.10m).Settle(a, b, Now));
        Assert.Equal((0.20m, 0.10m), (a.Balance.Amount, b.Balance.Amount));
    }

    [Fact]
    public void Insufficient_funds_fails_without_touching_balances()
    {
        var (a, b) = (Acc(5m), Acc(1m));
        var t = Move(a, b, 5.01m);
        Assert.False(t.Settle(a, b, Now));
        Assert.Equal((TransferStatus.Failed, "INSUFFICIENT_FUNDS"), (t.Status, t.FailureReason));
        Assert.Equal((5m, 1m), (a.Balance.Amount, b.Balance.Amount));
    }

    [Fact]
    public void Missing_account_and_other_currency_fail()
    {
        var a = Acc(10m);
        var missing = Move(a, Acc(0m), 1m);
        missing.Settle(a, null, Now);
        Assert.Equal("ACCOUNT_NOT_FOUND", missing.FailureReason);

        var usd = Acc(0m, "USD");
        var mixed = Move(a, usd, 1m);
        mixed.Settle(a, usd, Now);
        Assert.Equal("CURRENCY_MISMATCH", mixed.FailureReason);
    }

    [Fact]
    public void A_transfer_settles_only_once()
    {
        var (a, b) = (Acc(10m), Acc(0m));
        var t = Move(a, b, 1m);
        t.Settle(a, b, Now);
        Assert.Equal("ALREADY_SETTLED", Assert.Throws<DomainException>(() => t.Settle(a, b, Now)).Code);
    }

    [Theory]
    [InlineData("1.001", "MXN", "INVALID_AMOUNT")]
    [InlineData("1", "PESOS", "INVALID_CURRENCY")]
    public void Money_rejects_bad_input(string amount, string currency, string code) =>
        Assert.Equal(code, Assert.Throws<DomainException>(() =>
            new Money(decimal.Parse(amount, System.Globalization.CultureInfo.InvariantCulture), currency)).Code);
}
