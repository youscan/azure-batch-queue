using AzureMessageQueue;
using Microsoft.Extensions.Logging;

namespace AzureBatchQueue;

internal static partial class QueueLog
{
    [LoggerMessage(1007, LogLevel.Warning, "Queue {queueName} was not found when flushing {messageId} with {itemsCount} items left.")]
    public static partial void QueueNotFoundOnFlush(this ILogger logger, Exception exception, string queueName, MessageId messageId, int itemsCount);

    [LoggerMessage(1008, LogLevel.Error, "Accessing already flushed message with {messageId}.")]
    public static partial void FlushedMessageAccessed(this ILogger logger, Exception exception, MessageId messageId);

    [LoggerMessage(1009, LogLevel.Error, "Unhandled exception when flushing message {messageId}.")]
    public static partial void FlushFailed(this ILogger logger, Exception exception, MessageId messageId);

    [LoggerMessage(1010, LogLevel.Warning, "Message {MsgId} was not fully processed within a timeout ({FlushPeriod}) sec in queue {QueueName}." +
        " {RemainingCount} items were not completed ({NotProcessed} not processed on time and {FailedCount} failed) from {TotalCount} total")]
    public static partial void BatchIncomplete(this ILogger logger, MessageId msgId, double flushPeriod, string queueName,
        int remainingCount, int notProcessed, int failedCount, int totalCount);

    [LoggerMessage(1011, LogLevel.Debug, "Message {msgId} was fully processed with {totalCount} items")]
    public static partial void BatchProcessed(this ILogger logger, MessageId msgId, int totalCount);

    [LoggerMessage(1012, LogLevel.Warning, "Message {MsgId} was quarantined after {DequeueCount} unsuccessful attempts in queue {QueueName}." +
        " {RemainingCount} items were not completed ({NotProcessed} not processed on time and {FailedCount} failed) from {TotalCount} total")]
    public static partial void BatchQuarantined(this ILogger logger, MessageId msgId, long dequeueCount, string queueName,
        int remainingCount, int notProcessed, int failedCount, int totalCount);

    [LoggerMessage(1013, LogLevel.Error, "VisibilityTimeout {VisibilityTimeout} cannot be less that 1 sec." +
        " UtcNow: {UtcNow}, MessageVisibleTime: {MessageVisibleTime}, InsertedOn: {InsertedOn}")]
    public static partial void InvalidVisibilityTimeout(this ILogger logger, TimeSpan visibilityTimeout, string utcNow,
        string messageVisibleTime, string insertedOn);
}
