namespace Engine.Domain;

/// <summary>Regla de negocio rota. Code es estable y se puede exponer al cliente.</summary>
public sealed class DomainException(string code, string message) : Exception(message)
{
    public string Code { get; } = code;
}
