using System.Diagnostics;
using System.Text;
using System.Text.Json;
using System.Diagnostics.CodeAnalysis;
using Azure.Core;
using Azure.Storage.Blobs;
using Azure.Storage.Queues;
using AzureMessageQueue;
using FluentAssertions;
using NUnit.Framework;

namespace AzureBatchQueue.Tests;

[TestFixture]
public class MessageQueueOptionsTests
{
    const string Connection = "UseDevelopmentStorage=true";
    const string OverflowPointerKey = "__MSQ_QUEUE_BLOBNAME__";

    readonly List<Func<Task>> cleanups = [];

    [TearDown]
    public async Task TearDown()
    {
        foreach (var cleanup in cleanups)
            await cleanup();

        cleanups.Clear();
    }

    [Test]
    public void Default_transport_matches_Azure_SDK_retry_defaults()
    {
        var transport = TransportOptions.Default;

        AssertRetry(new QueueClientOptions(), transport);
        AssertRetry(new BlobClientOptions(), transport);
    }

    [Test]
    public void Apply_sets_retry_options_on_queue_and_blob_client_options()
    {
        var transport = new TransportOptions
        {
            NetworkTimeout = TimeSpan.FromSeconds(7),
            MaxRetries = 2,
            RetryDelay = TimeSpan.FromMilliseconds(250),
            MaxRetryDelay = TimeSpan.FromSeconds(9),
            RetryMode = RetryMode.Fixed,
        };

        AssertRetry(transport.Apply(new QueueClientOptions()), transport);
        AssertRetry(transport.Apply(new BlobClientOptions()), transport);
    }

    [Test]
    public void ToQueueClientOptions_carries_transport_and_message_encoding()
    {
        var options = MessageQueueOptions<string>.Default with
        {
            MessageEncoding = QueueMessageEncoding.None,
            Transport = OneFixedRetry,
        };

        var clientOptions = options.ToQueueClientOptions();

        clientOptions.MessageEncoding.Should().Be(QueueMessageEncoding.None);
        AssertRetry(clientOptions, options.Transport);
    }

    [Test]
    public void ToBlobClientOptions_carries_transport()
    {
        var options = MessageQueueOptions<string>.Default with
        {
            Transport = OneFixedRetry,
        };

        AssertRetry(options.ToBlobClientOptions(), options.Transport);
    }

    [TestCase(10)]
    [TestCase(70 * 1024)]
    public async Task Send_to_unreachable_endpoint_fails_fast_when_transport_disables_retries(int messageLength)
    {
        const string unreachable = "DefaultEndpointsProtocol=http;AccountName=devstoreaccount1;" +
            "AccountKey=Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw==;" +
            "QueueEndpoint=http://127.0.0.1:1/devstoreaccount1;BlobEndpoint=http://127.0.0.1:1/devstoreaccount1;";
        var options = MessageQueueOptions<string>.Default with
        {
            Transport = TransportOptions.Default with { MaxRetries = 0, NetworkTimeout = TimeSpan.FromMilliseconds(500) },
        };
        var queue = new MessageQueue<string>(unreachable, QueueName(), options);

        var stopwatch = Stopwatch.StartNew();
        var send = () => queue.Send(new string('*', messageLength));
        await send.Should().ThrowAsync<Exception>();

        stopwatch.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(2));
    }

    [Test]
    public async Task Default_options_use_quarantine_and_overflow_names_and_blob_name_pointer()
    {
        var name = QueueName();
        var queue = await Create(name, MessageQueueOptions<string>.Default);

        await queue.Send(new string('*', 65 * 1024));

        (await RawQueue(name).ExistsAsync()).Value.Should().BeTrue();
        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeTrue();
        (await Container($"overflow-{name}").ExistsAsync()).Value.Should().BeTrue();

        var raw = (await RawQueue(name).PeekMessagesAsync(1)).Value.Single();
        using var pointer = JsonDocument.Parse(raw.Body.ToString());
        var blobName = pointer.RootElement.GetProperty(OverflowPointerKey).GetString()!;
        (await Container($"overflow-{name}").GetBlobClient(blobName).ExistsAsync()).Value.Should().BeTrue();
    }

    [Test]
    public async Task Receive_quarantines_into_custom_quarantine_queue()
    {
        var name = QueueName();
        var customName = $"quarantine-{name}";
        var options = MessageQueueOptions<string>.Default with
        {
            Quarantine = CustomNamedQuarantine(maxDequeueCount: 0),
        };
        var queue = await Create(name, options);

        await queue.Send("poison");
        (await queue.Receive()).Should().BeEmpty();

        var quarantined = (await RawQueue(customName).PeekMessagesAsync(10)).Value;
        quarantined.Select(x => x.Body.ToString()).Should().ContainSingle().Which.Should().Be("\"poison\"");
        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeFalse();
        (await queue.ReceiveFromQuarantine()).Single().Item.Should().Be("poison");
    }

    [Test]
    public async Task Receive_wraps_quarantined_message_with_custom_format()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 0));

        await queue.Send("poison");
        (await queue.Receive()).Should().BeEmpty();

        var raw = (await RawQueue($"{name}-quarantine").PeekMessagesAsync(1)).Value.Single();
        using var envelope = JsonDocument.Parse(raw.Body.ToString());
        envelope.RootElement.GetProperty("origin").GetString().Should().Be(name);
        Encoding.UTF8.GetString(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!))
            .Should().Be("\"poison\"");
    }

    [Test]
    public async Task ReceiveFromQuarantine_unwraps_custom_format()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 0));

        await queue.Send("poison");
        await queue.Receive();

        var received = (await queue.ReceiveFromQuarantine()).Single();
        received.Item.Should().Be("poison");
    }

    [Test]
    public async Task Dequarantine_puts_unwrapped_original_back_to_the_queue()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 1));

        await queue.QuarantineData("poison", CancellationToken.None);
        (await RawQueue($"{name}-quarantine").PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Contain("\"origin\"");

        await queue.Dequarantine();

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be("\"poison\"");
        (await queue.Receive()).Single().Item.Should().Be("poison");
    }

    [Test]
    public async Task Send_offloads_only_messages_over_custom_threshold_with_custom_pointer()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 5));

        var atThreshold = new string('a', 98);
        var overThreshold = new string('b', 99);
        await queue.Send(atThreshold);
        await queue.Send(overThreshold);

        var raw = (await RawQueue(name).PeekMessagesAsync(2)).Value;
        raw[0].Body.ToString().Should().Be($"\"{atThreshold}\"");
        using var pointer = JsonDocument.Parse(raw[1].Body.ToString());
        var blobName = pointer.RootElement.GetProperty("ptr").GetProperty("name").GetString()!;
        pointer.RootElement.GetProperty("ptr").GetProperty("container").GetString().Should().Be(containerName);
        blobName.Should().StartWith("custom/");
        (await Container(containerName).GetBlobClient(blobName).ExistsAsync()).Value.Should().BeTrue();
        (await Container($"overflow-{name}").ExistsAsync()).Value.Should().BeFalse();

        var received = await queue.Receive();
        received.Select(x => x.Item).Should().BeEquivalentTo(atThreshold, overThreshold);
        received.Single(x => x.Item == atThreshold).MessageId.BlobName.Should().BeNull();
        received.Single(x => x.Item == overThreshold).MessageId.BlobName.Should().Be(blobName);
    }

    [Test]
    public async Task DeleteMessage_deletes_blob_from_custom_container()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 5));

        await queue.Send(new string('b', 99));
        var message = (await queue.Receive()).Single();
        await queue.DeleteMessage(message.MessageId);

        (await Container(containerName).GetBlobClient(message.MessageId.BlobName!).ExistsAsync()).Value.Should().BeFalse();
    }

    [Test]
    public async Task Receive_quarantines_overflowed_message_with_custom_formats()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var item = new string('b', 99);
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 0));

        await queue.Send(item);
        var originalBlob = ReadPointer((await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString());
        (await queue.Receive()).Should().BeEmpty();

        var raw = (await RawQueue($"{name}-quarantine").PeekMessagesAsync(1)).Value.Single();
        using var envelope = JsonDocument.Parse(raw.Body.ToString());
        envelope.RootElement.GetProperty("origin").GetString().Should().Be(name);
        var inner = Encoding.UTF8.GetString(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!));
        var copiedBlob = ReadPointer(inner);
        copiedBlob.Should().NotBe(originalBlob);
        (await Container(containerName).GetBlobClient(copiedBlob).ExistsAsync()).Value.Should().BeTrue();
        (await Container(containerName).GetBlobClient(originalBlob).ExistsAsync()).Value.Should().BeFalse();

        var received = (await queue.ReceiveFromQuarantine()).Single();
        received.Item.Should().Be(item);
        received.MessageId.BlobName.Should().Be(copiedBlob);
    }

    [Test]
    public async Task ReceiveFromQuarantine_skips_message_that_cannot_be_unwrapped()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 5));
        await RawQueue($"{name}-quarantine").SendMessageAsync("not an envelope");
        await queue.QuarantineData("good", CancellationToken.None);

        var received = await queue.ReceiveFromQuarantine();

        received.Select(x => x.Item).Should().Equal("good");
        (await RawQueue($"{name}-quarantine").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(2);
    }

    [Test]
    public async Task Dequarantine_moves_good_messages_and_leaves_one_that_cannot_be_unwrapped()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 5));
        await RawQueue($"{name}-quarantine").SendMessageAsync("not an envelope");
        await queue.QuarantineData("good", CancellationToken.None);

        await queue.Dequarantine();

        (await queue.Receive()).Select(x => x.Item).Should().Equal("good");
        (await RawQueue($"{name}-quarantine").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(1);
    }

    [Test]
    public async Task Dequarantine_puts_overflowed_message_back_with_unwrapped_custom_pointer()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var item = new string('b', 99);
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 5));
        await queue.QuarantineData(item, CancellationToken.None);
        var quarantined = (await RawQueue($"{name}-quarantine").PeekMessagesAsync(1)).Value.Single();
        using var envelope = JsonDocument.Parse(quarantined.Body.ToString());
        var innerPointer = Encoding.UTF8.GetString(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!));

        await queue.Dequarantine();

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be(innerPointer);
        var received = (await queue.Receive()).Single();
        received.Item.Should().Be(item);
        received.MessageId.BlobName.Should().Be(ReadPointer(innerPointer));
    }

    [Test]
    public async Task UpdateMessage_offloads_grown_item_under_custom_container_and_pointer()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var item = new string('g', 200);
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 5));
        await queue.Send("small");
        var message = (await queue.Receive()).Single();

        await queue.UpdateMessage(message.MessageId, item);

        using var pointer = JsonDocument.Parse((await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString());
        var blobName = pointer.RootElement.GetProperty("ptr").GetProperty("name").GetString()!;
        blobName.Should().StartWith("custom/");
        (await Container(containerName).GetBlobClient(blobName).ExistsAsync()).Value.Should().BeTrue();
        (await queue.Receive()).Single().Item.Should().Be(item);
    }

    [Test]
    public async Task UpdateMessage_inlines_shrunk_item_and_deletes_custom_blob()
    {
        var name = QueueName();
        var containerName = $"custom-{name}";
        var queue = await Create(name, CustomOverflowOptions(containerName, maxDequeueCount: 5));
        await queue.Send(new string('g', 200));
        var message = (await queue.Receive()).Single();
        message.MessageId.BlobName.Should().NotBeNull();

        await queue.UpdateMessage(message.MessageId, "small");

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be("\"small\"");
        (await Container(containerName).GetBlobClient(message.MessageId.BlobName!).ExistsAsync()).Value.Should().BeFalse();
    }

    [Test]
    public async Task Null_options_behave_as_default_options()
    {
        var name = QueueName();
        var queue = new MessageQueue<string>(Connection, name, (MessageQueueOptions<string>?)null);
        await Init(queue);

        await queue.Send(new string('*', 65 * 1024));

        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeTrue();
        var raw = (await RawQueue(name).PeekMessagesAsync(1)).Value.Single();
        using var pointer = JsonDocument.Parse(raw.Body.ToString());
        var blobName = pointer.RootElement.GetProperty(OverflowPointerKey).GetString()!;
        (await Container($"overflow-{name}").GetBlobClient(blobName).ExistsAsync()).Value.Should().BeTrue();
    }

    [Test]
    public async Task BatchQueue_with_null_options_behaves_as_default_options()
    {
        var name = QueueName();
        var batchQueue = new BatchQueue<string>(Connection, name, (MessageQueueOptions<string[]>?)null);
        await batchQueue.Init();
        cleanups.Add(async () =>
        {
            await batchQueue.Delete();
            await Container($"overflow-{name}").DeleteIfExistsAsync();
        });

        await batchQueue.Send(["a"]);

        (await batchQueue.Receive()).Select(x => x.Item).Should().Equal("a");
        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeTrue();
    }

    [TestCase(QueueMessageEncoding.Base64, 0)]
    [TestCase(QueueMessageEncoding.Base64, -1)]
    [TestCase(QueueMessageEncoding.Base64, 49153)]
    [TestCase(QueueMessageEncoding.None, 0)]
    [TestCase(QueueMessageEncoding.None, 65537)]
    public void Constructor_rejects_MaxInlineMessageBytes_outside_encoding_limit(QueueMessageEncoding encoding, int maxInlineBytes)
    {
        var options = InlineLimitOptions(encoding, maxInlineBytes);

        var create = () => new MessageQueue<string>(Connection, QueueName(), options);

        create.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("options");
    }

    [TestCase(QueueMessageEncoding.Base64, 1)]
    [TestCase(QueueMessageEncoding.Base64, 49152)]
    [TestCase(QueueMessageEncoding.None, 65536)]
    public void Constructor_accepts_MaxInlineMessageBytes_up_to_encoding_limit(QueueMessageEncoding encoding, int maxInlineBytes)
    {
        var options = InlineLimitOptions(encoding, maxInlineBytes);

        var create = () => new MessageQueue<string>(Connection, QueueName(), options);

        create.Should().NotThrow();
    }

    [Test]
    public async Task Constructor_with_maxDequeueCount_applies_it_to_default_options()
    {
        var name = QueueName();
        var queue = new MessageQueue<string>(Connection, name, maxDequeueCount: 2);
        await Init(queue);
        var visibility = TimeSpan.FromSeconds(1);

        await queue.Send("poison");

        (await queue.Receive(visibilityTimeout: visibility)).Should().HaveCount(1);
        await Task.Delay(visibility + TimeSpan.FromMilliseconds(300));
        (await queue.Receive(visibilityTimeout: visibility)).Should().HaveCount(1);
        await Task.Delay(visibility + TimeSpan.FromMilliseconds(300));
        (await queue.Receive(visibilityTimeout: visibility)).Should().BeEmpty();

        (await queue.ReceiveFromQuarantine()).Single().Item.Should().Be("poison");
    }

    [Test]
    public async Task BatchQueue_with_options_quarantines_into_custom_queue()
    {
        var name = QueueName();
        var options = MessageQueueOptions<string[]>.Default with
        {
            Quarantine = CustomNamedQuarantine(maxDequeueCount: 1),
        };
        var batchQueue = new BatchQueue<string>(Connection, name, options);
        await batchQueue.Init();
        cleanups.Add(async () =>
        {
            await batchQueue.Delete();
            await Container($"overflow-{name}").DeleteIfExistsAsync();
        });

        var batch = new[] { "orange", "banana", "apple" };
        await batchQueue.Send(batch);

        var visibilityTimeout = TimeSpan.FromSeconds(3);
        var response = await batchQueue.Receive(visibilityTimeout: visibilityTimeout);
        response.Select(x => x.Item).Should().BeEquivalentTo(batch);

        await Task.Delay(visibilityTimeout);

        (await RawQueue($"quarantine-{name}").PeekMessagesAsync(10)).Value.Should().HaveCount(1);
        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeFalse();
        (await batchQueue.GetItemsFromQuarantine()).Should().BeEquivalentTo(batch);
    }

    static string QueueName() => $"options-test-{Guid.NewGuid():N}";

    static QueueClient RawQueue(string name) =>
        new(Connection, name, new QueueClientOptions { MessageEncoding = QueueMessageEncoding.Base64 });

    static BlobContainerClient Container(string name) => new(Connection, name);

    async Task<MessageQueue<string>> Create(string name, MessageQueueOptions<string> options)
    {
        var queue = new MessageQueue<string>(Connection, name, options);
        await Init(queue);
        return queue;
    }

    async Task Init(MessageQueue<string> queue)
    {
        await queue.Init();
        cleanups.Add(() => queue.Delete(deleteBlobs: true));
    }

    static MessageQueueOptions<string> EnvelopeOptions(int maxDequeueCount) =>
        MessageQueueOptions<string>.Default with
        {
            Quarantine = QuarantineOptions.Default with { MaxDequeueCount = maxDequeueCount, Format = new EnvelopeQuarantineFormat() },
        };

    static MessageQueueOptions<string> CustomOverflowOptions(string containerName, int maxDequeueCount) =>
        MessageQueueOptions<string>.Default with
        {
            Overflow = new OverflowOptions
            {
                ContainerName = _ => containerName,
                MaxInlineMessageBytes = 100,
                Format = new PointerOverflowFormat(),
            },
            Quarantine = QuarantineOptions.Default with { MaxDequeueCount = maxDequeueCount, Format = new EnvelopeQuarantineFormat() },
        };

    static MessageQueueOptions<string> InlineLimitOptions(QueueMessageEncoding encoding, int maxInlineBytes) =>
        MessageQueueOptions<string>.Default with
        {
            MessageEncoding = encoding,
            Overflow = OverflowOptions.Default with { MaxInlineMessageBytes = maxInlineBytes },
        };

    static TransportOptions OneFixedRetry => TransportOptions.Default with { MaxRetries = 1, RetryMode = RetryMode.Fixed };

    static void AssertRetry(ClientOptions clientOptions, TransportOptions transport)
    {
        var retry = clientOptions.Retry;
        retry.NetworkTimeout.Should().Be(transport.NetworkTimeout);
        retry.MaxRetries.Should().Be(transport.MaxRetries);
        retry.Delay.Should().Be(transport.RetryDelay);
        retry.MaxDelay.Should().Be(transport.MaxRetryDelay);
        retry.Mode.Should().Be(transport.RetryMode);
    }

    static QuarantineOptions CustomNamedQuarantine(int maxDequeueCount) =>
        QuarantineOptions.Default with { QueueName = q => $"quarantine-{q}", MaxDequeueCount = maxDequeueCount };

    static string ReadPointer(string body)
    {
        new PointerOverflowFormat().TryReadPointer(BinaryData.FromString(body), out var blobName).Should().BeTrue();
        return blobName!;
    }

    class EnvelopeQuarantineFormat : IQuarantineFormat
    {
        public BinaryData Wrap(BinaryData message, string originQueue) =>
            BinaryData.FromObjectAsJson(new { origin = originQueue, raw = Convert.ToBase64String(message.ToArray()) });

        public BinaryData Unwrap(BinaryData quarantined)
        {
            using var envelope = JsonDocument.Parse(quarantined);
            return BinaryData.FromBytes(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!));
        }
    }

    class PointerOverflowFormat : IOverflowFormat
    {
        public string NewBlobName() => $"custom/{Guid.NewGuid():N}.bin";

        public BinaryData Pointer(string container, string blobName) =>
            BinaryData.FromObjectAsJson(new { ptr = new { container, name = blobName } });

        public bool TryReadPointer(BinaryData message, [NotNullWhen(true)] out string? blobName)
        {
            blobName = null;
            try
            {
                using var document = JsonDocument.Parse(message);
                if (document.RootElement.ValueKind != JsonValueKind.Object ||
                    !document.RootElement.TryGetProperty("ptr", out var ptr))
                    return false;

                blobName = ptr.GetProperty("name").GetString();
                return blobName != null;
            }
            catch (JsonException)
            {
                return false;
            }
        }
    }
}
