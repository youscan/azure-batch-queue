using System.Text;
using System.Text.Json;
using Azure.Storage.Queues;
using AzureMessageQueue;
using FluentAssertions;
using NUnit.Framework;

namespace AzureBatchQueue.Tests;

[TestFixture]
public class MessageQueueOptionsTests
{
    const string Connection = "UseDevelopmentStorage=true";
    const int InlineBoundaryLength = 49147;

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
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 0));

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
    public async Task Automatic_quarantine_of_inline_message_that_overflows_when_wrapped_keeps_the_message()
    {
        var name = QueueName();
        var item = new string('a', InlineBoundaryLength);
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 0));
        await queue.Send(item);

        (await queue.Receive()).Should().BeEmpty();

        (await RawQueue(name).GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(0);
        (await RawQueue($"quarantine-{name}").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(1);

        await queue.Dequarantine();

        var reader = new MessageQueue<string>(Connection, name, EnvelopeOptions(maxDequeueCount: 5));
        (await reader.Receive()).Select(x => x.Item).Should().Equal(item);
    }

    [Test]
    public async Task QuarantineData_of_inline_item_that_overflows_when_wrapped_keeps_the_item()
    {
        var name = QueueName();
        var item = new string('a', InlineBoundaryLength);
        var queue = await Create(name, EnvelopeOptions(maxDequeueCount: 5));

        await queue.QuarantineData(item, CancellationToken.None);

        (await RawQueue($"quarantine-{name}").GetPropertiesAsync()).Value.ApproximateMessagesCount.Should().Be(1);

        await queue.Dequarantine();

        (await queue.Receive()).Select(x => x.Item).Should().Equal(item);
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
        var options = MessageQueueOptions<string>.Default with
        {
            MessageEncoding = encoding,
            Overflow = OverflowOptions.Default with { MaxInlineMessageBytes = maxInlineBytes },
        };

        var create = () => new MessageQueue<string>(Connection, QueueName(), options);

        if (valid)
            create.Should().NotThrow();
        else
            create.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("options");
    }

    static string QueueName() => $"options-test-{Guid.NewGuid():N}";

    static QueueClient RawQueue(string name) =>
        new(Connection, name, new QueueClientOptions { MessageEncoding = QueueMessageEncoding.Base64 });

    async Task<MessageQueue<string>> Create(string name, MessageQueueOptions<string> options)
    {
        var queue = new MessageQueue<string>(Connection, name, options);
        await queue.Init();
        cleanups.Add(() => queue.Delete(deleteBlobs: true));
        return queue;
    }

    static MessageQueueOptions<string> EnvelopeOptions(int maxDequeueCount) =>
        MessageQueueOptions<string>.Default with
        {
            Quarantine = QuarantineOptions.Default with
            {
                QueueName = q => $"quarantine-{q}",
                MaxDequeueCount = maxDequeueCount,
                Format = new EnvelopeQuarantineFormat(),
            },
        };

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
}
