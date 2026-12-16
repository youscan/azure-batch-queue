using Azure;
using Azure.Storage.Blobs;
using Azure.Storage.Queues;
using Azure.Storage.Queues.Models;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace AzureMessageQueue;

public class MessageQueue<T>
{
    ILogger logger;
    readonly MessageQueueOptions<T> options;
    const int MaxMessagesReceive = 32;

    readonly QueueClient queue;
    readonly QueueClient quarantineQueue;
    readonly BlobContainerClient container;

    public MessageQueue(string connectionString, string queueName,
        MessageQueueOptions<T>? options,
        ILogger? logger = null)
    {
        this.options = (options ?? MessageQueueOptions<T>.Default).Validate();
        queue = this.options.MainQueueClient(connectionString, queueName);
        quarantineQueue = this.options.QuarantineQueueClient(connectionString, queueName);
        container = this.options.OverflowContainerClient(connectionString, queueName);

        this.logger = logger ?? NullLogger.Instance;
    }

    public MessageQueue(string connectionString, string queueName,
        int maxDequeueCount = 5,
        IMessageQueueSerializer<T>? serializer = null,
        ILogger? logger = null)
        : this(connectionString, queueName, MessageQueueOptions<T>.Default with
        {
            Serializer = serializer ?? MessageQueueOptions<T>.Default.Serializer,
            Quarantine = QuarantineOptions.Default with { MaxDequeueCount = maxDequeueCount },
        }, logger)
    {
    }

    public string Name => queue.Name;

    public async Task Send(T item, TimeSpan? visibilityTimeout = null, CancellationToken ct = default)
    {
        var payload = await SerializeAndOffloadIfBig(item, ct: ct);
        await SendPayload(queue, payload.Data, payload.BlobName, ct, visibilityTimeout ?? TimeSpan.Zero);
    }

    public async Task DeleteMessage(MessageId id, CancellationToken ct = default)
    {
        await DeleteQueueMessage(queue, id, ct);
        if (id.BlobName is not null)
            await DeleteBlob(id, ct);
    }

    public async Task<MessageId> UpdateMessage(MessageId id, T? item, TimeSpan visibilityTimeout = default, CancellationToken ct = default)
    {
        logger.UpdatingMessage(id.Id, queue.Name, id.BlobName);
        if (item == null)
        {
            var receipt = await queue.UpdateMessageAsync(id.Id, id.PopReceipt, (BinaryData?)null, visibilityTimeout, ct);
            logger.MessageUpdated(id.Id, queue.Name, id.BlobName, id.BlobName);
            return id with { PopReceipt = receipt.Value.PopReceipt };
        }

        var payload = await SerializeAndOffloadIfBig(item, id.BlobName, ct);
        var updated = await queue.UpdateMessageAsync(id.Id, id.PopReceipt, payload.Data, visibilityTimeout, ct);
        logger.MessageUpdated(id.Id, queue.Name, payload.BlobName, id.BlobName);
        if (!payload.Offloaded && id.BlobName != null)
            await DeleteBlob(id, ct);
        return new MessageId(id.Id, updated.Value.PopReceipt, payload.BlobName);
    }

    async Task<Payload> SerializeAndOffloadIfBig(T item, string? blobName = null, CancellationToken ct = default)
    {
        using var stream = MemoryStreamManager.RecyclableMemory.GetStream("QueueMessage");
        options.Serializer.Serialize(stream, item);

        stream.Position = 0;

        if (stream.Length <= options.Overflow.MaxInlineMessageBytes)
            return Payload.FitsInMessage(stream);

        blobName ??= options.Overflow.Format.NewBlobName();
        logger.UploadingBlob(blobName, queue.Name, stream.Length);
        var uploaded = await container.GetBlobClient(blobName).UploadAsync(stream, overwrite: true, ct);
        logger.BlobUploaded(blobName, queue.Name, uploaded.Value.ETag.ToString(), uploaded.GetRawResponse().Headers.RequestId);
        return OffloadedToBlob(blobName);
    }

    public async Task<QueueMessage<T>[]> Receive(int maxMessages = MaxMessagesReceive, TimeSpan? visibilityTimeout = null,
        CancellationToken ct = default)
    {
        var r = await queue.ReceiveMessagesAsync(maxMessages, visibilityTimeout, cancellationToken: ct);

        if (!r.HasValue)
            return Array.Empty<QueueMessage<T>>();

        foreach (var message in r.Value)
            LogReceived(queue, message, message.Body);

        var quarantineMessages = r.Value.Where(x => x.DequeueCount > options.Quarantine.MaxDequeueCount).ToList();
        var validMessages = r.Value.Except(quarantineMessages);

        var quarantine = Task.WhenAll(quarantineMessages.Select(x => QuarantineMessage(x, ct)));
        var response = Task.WhenAll(validMessages.Select(x => ToQueueMessage(x, ct)));

        await Task.WhenAll(quarantine, response);
        return response.Result.Where(x => x != null).ToArray()!;
    }

    public async Task<QueueMessage<T>[]> ReceiveFromQuarantine(int maxMessages = MaxMessagesReceive, TimeSpan? visibilityTimeout = null,
        CancellationToken ct = default)
    {
        var r = await quarantineQueue.ReceiveMessagesAsync(maxMessages, visibilityTimeout, cancellationToken: ct);

        if (!r.HasValue)
            return Array.Empty<QueueMessage<T>>();

        var queueMessages = await Task.WhenAll(r.Value.Select(x => ToQueueMessage(x, ct, fromQuarantine: true)));

        return queueMessages.Where(x => x != null).ToArray()!;
    }

    async Task QuarantineMessage(QueueMessage queueMessage, CancellationToken ct = default)
    {
        string? blobName = null;
        try
        {
            BinaryData messageBody;
            string? quarantineBlobName = null;

            if (options.Overflow.Format.TryReadPointer(queueMessage.Body, out blobName))
            {
                var newBlobName = await TryCopyBlobForQuarantine(blobName, queueMessage, ct);
                if (newBlobName == null)
                    return;

                messageBody = OffloadedToBlob(newBlobName).Data;
                quarantineBlobName = newBlobName;
            }
            else
            {
                messageBody = queueMessage.Body;
            }

            var wrapped = await WrapForQuarantine(messageBody, quarantineBlobName, ct);
            await SendPayload(quarantineQueue, wrapped.Data, wrapped.BlobName, ct);

            var messageId = new MessageId(queueMessage.MessageId, queueMessage.PopReceipt, blobName);
            await DeleteMessage(messageId, ct);

            logger.MessageQuarantined(queueMessage.MessageId, queueMessage.PopReceipt, queueMessage.DequeueCount);
        }
        catch (Exception ex)
        {
            logger.QuarantineFailed(queueMessage.MessageId, queueMessage.PopReceipt, blobName, ex);
        }
    }

    // Why not just move the message from main queue to quarantine queue?
    // Because on message quarantine, we can put the message into quarantine queue, and then the service stops and we don't delete it from the main queue.
    // In this case, later we will insert a duplicate message to quarantine, with the same ref to blob.
    // When one message is processed, we remove the blob. The other message will have a BlobNotFound error.
    // So it's better to do some more heavy-lifting and copy blob content on quarantine.
    async Task<string?> TryCopyBlobForQuarantine(string sourceBlobName, QueueMessage message, CancellationToken ct)
    {
        var sourceBlobClient = container.GetBlobClient(sourceBlobName);
        var newBlobName = options.Overflow.Format.NewBlobName();
        var destinationBlobClient = container.GetBlobClient(newBlobName);

        BinaryData content;
        try
        {
            var downloaded = await sourceBlobClient.DownloadContentAsync(ct);
            content = downloaded.Value.Content;
            logger.BlobDownloaded(sourceBlobName, message.MessageId, queue.Name,
                downloaded.Value.Details.ETag.ToString(), downloaded.GetRawResponse().Headers.RequestId);
        }
        catch (RequestFailedException ex) when (ex is { Status: 404, ErrorCode: "BlobNotFound" })
        {
            await DeleteMissingBlobMessage(message, sourceBlobName, ex, ct);
            return null;
        }
        logger.UploadingBlob(newBlobName, queue.Name, content.ToMemory().Length);
        var uploaded = await destinationBlobClient.UploadAsync(content, ct);
        logger.BlobUploaded(newBlobName, queue.Name, uploaded.Value.ETag.ToString(), uploaded.GetRawResponse().Headers.RequestId);

        logger.BlobCopiedForQuarantine(sourceBlobName, newBlobName, message.MessageId);

        return newBlobName;
    }

    public async Task Dequarantine(CancellationToken ct = default)
    {
        do
        {
            var response = await quarantineQueue.ReceiveMessagesAsync(MaxMessagesReceive, cancellationToken: ct);

            if (!response.HasValue || response.Value.Length == 0)
                return;

            foreach (var msg in response.Value)
            {
                var body = TryUnwrap(msg);
                if (body == null)
                    continue;

                LogReceived(quarantineQueue, msg, body);
                options.Overflow.Format.TryReadPointer(body, out var blobName);
                await SendPayload(queue, body, blobName, ct, TimeSpan.Zero);
                await DeleteQueueMessage(quarantineQueue, new MessageId(msg.MessageId, msg.PopReceipt, blobName), ct);
            }
        } while (!ct.IsCancellationRequested);
    }

    public async Task QuarantineData(T item, CancellationToken ct)
    {
        var payload = await SerializeAndOffloadIfBig(item, ct: ct);
        var wrapped = await WrapForQuarantine(payload.Data, payload.BlobName, ct);
        await SendPayload(quarantineQueue, wrapped.Data, wrapped.BlobName, ct);
    }

    async Task<Payload> WrapForQuarantine(BinaryData body, string? blobName, CancellationToken ct)
    {
        var wrapped = options.Quarantine.Format.Wrap(body, queue.Name);
        if (blobName != null || options.FitsInQueueMessage(wrapped))
            return new Payload(wrapped, blobName != null, blobName);

        var newBlobName = options.Overflow.Format.NewBlobName();
        logger.UploadingBlob(newBlobName, queue.Name, body.ToMemory().Length);
        var uploaded = await container.GetBlobClient(newBlobName).UploadAsync(body, overwrite: true, ct);
        logger.BlobUploaded(newBlobName, queue.Name, uploaded.Value.ETag.ToString(), uploaded.GetRawResponse().Headers.RequestId);

        var pointer = OffloadedToBlob(newBlobName);
        return pointer with { Data = options.Quarantine.Format.Wrap(pointer.Data, queue.Name) };
    }

    async Task<QueueMessage<T>?> ToQueueMessage(QueueMessage m, CancellationToken ct, bool fromQuarantine = false)
    {
        var payload = m.Body;
        if (fromQuarantine)
        {
            var unwrapped = TryUnwrap(m);
            if (unwrapped == null)
                return null;

            payload = unwrapped;
            LogReceived(quarantineQueue, m, payload);
        }

        if (options.Overflow.Format.TryReadPointer(payload, out var blobName))
        {
            try
            {
                var blobData = await container.GetBlobClient(blobName).DownloadContentAsync(ct);
                payload = blobData.Value.Content;
                logger.BlobDownloaded(blobName, m.MessageId, fromQuarantine ? quarantineQueue.Name : queue.Name,
                    blobData.Value.Details.ETag.ToString(), blobData.GetRawResponse().Headers.RequestId);
            }
            catch (RequestFailedException ex) when (!fromQuarantine && ex is { Status: 404, ErrorCode: "BlobNotFound" })
            {
                await DeleteMissingBlobMessage(m, blobName, ex, ct);
                return null;
            }
            catch (Exception ex)
            {
                logger.BlobDownloadFailed(blobName, m.MessageId, ex);
                throw;
            }
        }

        T? item;
        try
        {
            item = options.Serializer.Deserialize(payload)!;
        }
        catch (Exception ex)
        {
            logger.MessageDeserializationFailed(m.MessageId, ex);

            if (!fromQuarantine)
                await QuarantineMessage(m, ct);

            return null;
        }

        var metadata = new QueueMessageMetadata(m.NextVisibleOn!.Value, m.InsertedOn!.Value, m.DequeueCount);
        var messageId = new MessageId(m.MessageId, m.PopReceipt, blobName);
        var msg = new QueueMessage<T>(item, messageId, metadata);
        return msg;
    }

    async Task DeleteMissingBlobMessage(QueueMessage message, string blobName, RequestFailedException error, CancellationToken ct)
    {
        await DeleteQueueMessage(queue, new MessageId(message.MessageId, message.PopReceipt, blobName), ct);

        logger.MissingBlobMessageDeleted(message.MessageId, queue.Name, blobName, error);
    }

    async Task SendPayload(QueueClient target, BinaryData data, string? blobName, CancellationToken ct, TimeSpan? visibilityTimeout = null)
    {
        var operationId = Guid.NewGuid();
        logger.SendingMessage(target.Name, blobName, operationId);
        try
        {
            var sent = await target.SendMessageAsync(data, visibilityTimeout, cancellationToken: ct);
            logger.MessageSent(sent.Value.MessageId, target.Name, blobName, operationId, sent.GetRawResponse().Headers.RequestId);
        }
        catch (RequestFailedException ex)
        {
            logger.MessageSendFailed(ex, target.Name, blobName, operationId, ex.Status, ex.ErrorCode, ex.GetRawResponse()?.Headers.RequestId);
            throw;
        }
    }

    async Task DeleteQueueMessage(QueueClient source, MessageId id, CancellationToken ct)
    {
        logger.DeletingMessage(id.Id, source.Name, id.BlobName);
        await source.DeleteMessageAsync(id.Id, id.PopReceipt, ct);
        logger.MessageDeleted(id.Id, source.Name, id.BlobName);
    }

    async Task DeleteBlob(MessageId id, CancellationToken ct)
    {
        logger.DeletingBlob(id.BlobName!, id.Id, queue.Name);
        var deleted = await container.DeleteBlobIfExistsAsync(id.BlobName!, cancellationToken: ct);
        logger.BlobDeleted(id.BlobName!, id.Id, queue.Name, deleted.Value, deleted.GetRawResponse()?.Headers.RequestId);
    }

    BinaryData? TryUnwrap(QueueMessage message)
    {
        try
        {
            return options.Quarantine.Format.Unwrap(message.Body);
        }
        catch (Exception ex)
        {
            logger.QuarantineUnwrapFailed(message.MessageId, quarantineQueue.Name, ex);
            return null;
        }
    }

    void LogReceived(QueueClient source, QueueMessage message, BinaryData body)
    {
        if (!logger.IsEnabled(LogLevel.Debug))
            return;

        options.Overflow.Format.TryReadPointer(body, out var blobName);
        logger.MessageReceived(message.MessageId, source.Name, blobName, message.DequeueCount);
    }

    public async Task Init() => await Task.WhenAll(queue.CreateIfNotExistsAsync(), quarantineQueue.CreateIfNotExistsAsync(), container.CreateIfNotExistsAsync());

    public async Task Delete(bool deleteBlobs = false)
    {
        logger.DeletingQueueStorage(queue.Name, deleteBlobs);
        var tasks = new List<Task> { queue.DeleteAsync(), quarantineQueue.DeleteAsync() };

        if (deleteBlobs)
            tasks.Add(container.DeleteAsync());

        await Task.WhenAll(tasks);
        logger.QueueStorageDeleted(queue.Name, deleteBlobs);
    }

    public async Task ClearMessages() => await queue.ClearMessagesAsync();

    public MessageQueue<T> WithLogger(ILogger queueLogger)
    {
        logger = queueLogger;
        return this;
    }

    Payload OffloadedToBlob(string blobName) =>
        new(options.Overflow.Format.Pointer(container.Name, blobName), true, blobName);

    record Payload(BinaryData Data, bool Offloaded, string? BlobName = null)
    {
        public static Payload FitsInMessage(MemoryStream stream) =>
            new(BinaryData.FromStream(stream), false);
    }
}

public record QueueMessage<T>(T Item, MessageId MessageId, QueueMessageMetadata Metadata);
public record QueueMessageMetadata(DateTimeOffset VisibilityTime, DateTimeOffset InsertedOn, long DequeueCount = 0);
public record MessageId(string Id, string PopReceipt, string? BlobName);
