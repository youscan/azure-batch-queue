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
    BinaryData Wrap(BinaryData message, string originQueue);
    BinaryData Unwrap(BinaryData quarantined);
}
