namespace Engine.Domain;

/// <summary>Cantidad exacta en una moneda. Usa decimal, nunca double, para no perder centavos.</summary>
public readonly record struct Money
{
    public decimal Amount { get; }
    public string Currency { get; }

    public Money(decimal amount, string currency)
    {
        if (string.IsNullOrWhiteSpace(currency) || currency.Length != 3 || !currency.All(char.IsAsciiLetter))
            throw new DomainException("INVALID_CURRENCY", "La moneda debe ser un código ISO 4217 de tres letras.");
        if (decimal.Round(amount, 2) != amount)
            throw new DomainException("INVALID_AMOUNT", "El monto admite como máximo dos decimales.");

        Amount = amount;
        Currency = currency.ToUpperInvariant();
    }

    public static Money operator +(Money a, Money b) => new(a.Amount + SameCurrency(a, b).Amount, a.Currency);
    public static Money operator -(Money a, Money b) => new(a.Amount - SameCurrency(a, b).Amount, a.Currency);

    private static Money SameCurrency(Money a, Money b) =>
        a.Currency == b.Currency
            ? b
            : throw new DomainException("CURRENCY_MISMATCH", $"No se puede operar {a.Currency} con {b.Currency}.");
}
