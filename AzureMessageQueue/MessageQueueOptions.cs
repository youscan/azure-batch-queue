using Azure.Storage.Queues;

namespace AzureMessageQueue;

public sealed record MessageQueueOptions<T>
{
    public static MessageQueueOptions<T> Default { get; } = new()
    {
        Serializer = new JsonSerializer<T>(),
        MessageEncoding = QueueMessageEncoding.Base64,
        Overflow = OverflowOptions.Default,
        Quarantine = QuarantineOptions.Default,
        Transport = TransportOptions.Default,
    };

    public required IMessageQueueSerializer<T> Serializer { get; init; }
    public required QueueMessageEncoding MessageEncoding { get; init; }
    public required OverflowOptions Overflow { get; init; }
    public required QuarantineOptions Quarantine { get; init; }
    public required TransportOptions Transport { get; init; }
}
