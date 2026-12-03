using Azure.Storage.Blobs;
using Azure.Storage.Queues;

namespace AzureMessageQueue;

static class MessageQueueOptionsExtensions
{
    const int MaxInlineBytesForBase64 = 48 * 1024;
    const int MaxQueueMessageBytes = 64 * 1024;
    const int MaxInlineBytesRaw = MaxQueueMessageBytes;

    internal static MessageQueueOptions<T> Validate<T>(this MessageQueueOptions<T> options)
    {
        var limit = options.MessageEncoding == QueueMessageEncoding.Base64 ? MaxInlineBytesForBase64 : MaxInlineBytesRaw;
        var max = options.Overflow.MaxInlineMessageBytes;
        if (max < 1 || max > limit)
            throw new ArgumentOutOfRangeException(nameof(options), max,
                $"MaxInlineMessageBytes must be between 1 and {limit} for {options.MessageEncoding} message encoding.");

        return options;
    }

    internal static bool FitsInQueueMessage<T>(this MessageQueueOptions<T> options, BinaryData data)
    {
        var length = data.ToMemory().Length;
        var encoded = options.MessageEncoding == QueueMessageEncoding.Base64 ? 4L * ((length + 2) / 3) : length;
        return encoded <= MaxQueueMessageBytes;
    }

    internal static QueueClient MainQueueClient<T>(this MessageQueueOptions<T> options, string connectionString, string queueName) =>
        new(connectionString, queueName, options.ToQueueClientOptions());

    internal static QueueClient QuarantineQueueClient<T>(this MessageQueueOptions<T> options, string connectionString, string queueName) =>
        new(connectionString, options.Quarantine.QueueName(queueName), options.ToQueueClientOptions());

    internal static BlobContainerClient OverflowContainerClient<T>(this MessageQueueOptions<T> options, string connectionString, string queueName) =>
        new(connectionString, options.Overflow.ContainerName(queueName), options.ToBlobClientOptions());

    internal static QueueClientOptions ToQueueClientOptions<T>(this MessageQueueOptions<T> options)
    {
        var clientOptions = options.Transport.Apply(new QueueClientOptions());
        clientOptions.MessageEncoding = options.MessageEncoding;
        return clientOptions;
    }

    internal static BlobClientOptions ToBlobClientOptions<T>(this MessageQueueOptions<T> options) =>
        options.Transport.Apply(new BlobClientOptions());
}
