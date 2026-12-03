namespace AzureMessageQueue;

public sealed record QuarantineOptions
{
    public static QuarantineOptions Default { get; } = new()
    {
        QueueName = queue => $"{queue}-quarantine",
        MaxDequeueCount = 5,
        Format = RawQuarantineFormat.Instance,
    };

    public required Func<string, string> QueueName { get; init; }
    public required int MaxDequeueCount { get; init; }
    public required IQuarantineFormat Format { get; init; }
}

public interface IQuarantineFormat
{
    /// <param name="originQueue">Name of the main queue the message came from.</param>
    BinaryData Wrap(BinaryData message, string originQueue);

    /// <summary>
    /// Must be the inverse of <see cref="Wrap"/>: <c>Unwrap(Wrap(x, q))</c> equals <c>x</c>.
    /// A message it throws on is logged and left in quarantine.
    /// </summary>
    BinaryData Unwrap(BinaryData quarantined);
}
