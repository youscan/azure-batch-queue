using Azure.Storage.Queues;
using AzureMessageQueue;
using FluentAssertions;
using NUnit.Framework;

namespace AzureBatchQueue.Tests;

[TestFixture]
public class MessageQueueOptionsTests
{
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

        var create = () => new MessageQueue<string>("UseDevelopmentStorage=true", $"options-test-{Guid.NewGuid():N}", options);

        if (valid)
            create.Should().NotThrow();
        else
            create.Should().Throw<ArgumentOutOfRangeException>().WithParameterName("options");
    }
}
