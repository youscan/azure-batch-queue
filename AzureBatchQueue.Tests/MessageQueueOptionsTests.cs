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

    readonly List<Func<Task>> cleanups = [];

    [TearDown]
    public async Task TearDown()
    {
        foreach (var cleanup in cleanups)
            await cleanup();

        cleanups.Clear();
    }

    [Test]
    public async Task Custom_quarantine_round_trips_wrapped_message()
    {
        var name = QueueName();
        var options = MessageQueueOptions<string>.Default with
        {
            Quarantine = CustomNamedQuarantine(maxDequeueCount: 0) with { Format = new EnvelopeQuarantineFormat() },
        };
        var queue = await Create(name, options);

        await queue.Send("poison");
        (await queue.Receive()).Should().BeEmpty();

        var raw = (await RawQueue($"quarantine-{name}").PeekMessagesAsync(1)).Value.Single();
        using var envelope = JsonDocument.Parse(raw.Body.ToString());
        envelope.RootElement.GetProperty("origin").GetString().Should().Be(name);
        Encoding.UTF8.GetString(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!))
            .Should().Be("\"poison\"");
        (await RawQueue($"{name}-quarantine").ExistsAsync()).Value.Should().BeFalse();

        await queue.Dequarantine();

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be("\"poison\"");
    }

    [Test]
    public async Task Custom_overflow_round_trips_offloaded_message()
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
        var small = received.Single(x => x.Item == atThreshold);
        var big = received.Single(x => x.Item == overThreshold);
        small.MessageId.BlobName.Should().BeNull();
        big.MessageId.BlobName.Should().Be(blobName);

        var grown = new string('g', 200);
        await queue.UpdateMessage(small.MessageId, grown);

        using var grownPointer = JsonDocument.Parse((await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString());
        var grownBlobName = grownPointer.RootElement.GetProperty("ptr").GetProperty("name").GetString()!;
        grownBlobName.Should().StartWith("custom/");
        (await Container(containerName).GetBlobClient(grownBlobName).ExistsAsync()).Value.Should().BeTrue();
        var grownMessage = (await queue.Receive()).Single();
        grownMessage.Item.Should().Be(grown);

        await queue.UpdateMessage(grownMessage.MessageId, "small");

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be("\"small\"");
        (await Container(containerName).GetBlobClient(grownMessage.MessageId.BlobName!).ExistsAsync()).Value.Should().BeFalse();

        await queue.DeleteMessage(big.MessageId);

        (await Container(containerName).GetBlobClient(big.MessageId.BlobName!).ExistsAsync()).Value.Should().BeFalse();
    }

    [Test]
    public async Task Overflowed_message_round_trips_quarantine_with_custom_formats()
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
        var innerPointer = Encoding.UTF8.GetString(Convert.FromBase64String(envelope.RootElement.GetProperty("raw").GetString()!));
        var copiedBlob = ReadPointer(innerPointer);
        copiedBlob.Should().NotBe(originalBlob);
        (await Container(containerName).GetBlobClient(copiedBlob).ExistsAsync()).Value.Should().BeTrue();
        (await Container(containerName).GetBlobClient(originalBlob).ExistsAsync()).Value.Should().BeFalse();

        var quarantined = (await queue.ReceiveFromQuarantine(visibilityTimeout: ShortVisibility)).Single();
        quarantined.Item.Should().Be(item);
        quarantined.MessageId.BlobName.Should().Be(copiedBlob);

        await WaitForVisibility();
        await queue.Dequarantine();

        (await RawQueue(name).PeekMessagesAsync(1)).Value.Single().Body.ToString().Should().Be(innerPointer);
        // maxDequeueCount 0 would quarantine the restored message again, so read it through a queue that tolerates a first dequeue
        var reader = new MessageQueue<string>(Connection, name, CustomOverflowOptions(containerName, maxDequeueCount: 5));
        var restored = (await reader.Receive()).Single();
        restored.Item.Should().Be(item);
        restored.MessageId.BlobName.Should().Be(copiedBlob);
    }

    [Test]
    public async Task Message_that_cannot_be_unwrapped_stays_in_quarantine()
    {
        var name = QueueName();
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 5));
        await RawQueue($"{name}-quarantine").SendMessageAsync("not an envelope");
        await queue.QuarantineData("good", CancellationToken.None);

        var received = await queue.ReceiveFromQuarantine(visibilityTimeout: ShortVisibility);

        received.Select(x => x.Item).Should().Equal("good");
        (await RawQueue($"{name}-quarantine").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(2);

        await WaitForVisibility();
        await queue.Dequarantine();

        (await queue.Receive()).Select(x => x.Item).Should().Equal("good");
        (await RawQueue($"{name}-quarantine").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(1);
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

    [TestCase(QueueMessageEncoding.Base64, 0, false)]
    [TestCase(QueueMessageEncoding.Base64, 1, true)]
    [TestCase(QueueMessageEncoding.Base64, 49152, true)]
    [TestCase(QueueMessageEncoding.Base64, 49153, false)]
    [TestCase(QueueMessageEncoding.None, 0, false)]
    [TestCase(QueueMessageEncoding.None, 65536, true)]
    [TestCase(QueueMessageEncoding.None, 65537, false)]
    public void Constructor_validates_MaxInlineMessageBytes_against_encoding_limit(QueueMessageEncoding encoding, int maxInlineBytes, bool valid)
    {
        var options = InlineLimitOptions(encoding, maxInlineBytes);

        var create = () => new MessageQueue<string>(Connection, QueueName(), options);

        if (valid)
            create.Should().NotThrow();
        else
            create.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("options");
    }

    [Test]
    public void Default_transport_matches_Azure_SDK_retry_defaults()
    {
        // If this fails after an Azure SDK upgrade, decide deliberately whether TransportOptions.Default follows the new SDK defaults.
        var transport = TransportOptions.Default;

        AssertRetry(new QueueClientOptions(), transport);
        AssertRetry(new BlobClientOptions(), transport);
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

    static readonly TimeSpan ShortVisibility = TimeSpan.FromSeconds(1);

    // Queue visibility has one-second granularity; the margin keeps messages taken by ReceiveFromQuarantine visible to Dequarantine
    static Task WaitForVisibility() => Task.Delay(ShortVisibility * 2);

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
