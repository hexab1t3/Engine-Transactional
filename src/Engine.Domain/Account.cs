namespace Engine.Domain;

public sealed class Account(Guid id, Money balance)
{
    public Guid Id { get; } = id;
    public Money Balance { get; private set; } = balance;

    public bool CanDebit(Money amount) => Balance.Currency == amount.Currency && Balance.Amount >= amount.Amount;

    public void Debit(Money amount)
    {
        if (!CanDebit(amount))
            throw new DomainException("INSUFFICIENT_FUNDS", "La cuenta origen no tiene saldo suficiente.");
        Balance -= amount;
    }

    public void Credit(Money amount) => Balance += amount;
}
