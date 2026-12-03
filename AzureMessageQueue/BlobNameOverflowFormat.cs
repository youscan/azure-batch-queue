using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

namespace AzureMessageQueue;

public sealed class BlobNameOverflowFormat : IOverflowFormat
{
    public static BlobNameOverflowFormat Instance { get; } = new();

    public string NewBlobName() => $"{DateTime.UtcNow:yyyy-MM-dd}/{DateTime.UtcNow:s}{Guid.NewGuid():N}.json.gzip";

    public BinaryData Pointer(string container, string blobName) => BinaryData.FromObjectAsJson(new BlobRef(blobName));

    public bool TryReadPointer(BinaryData message, [NotNullWhen(true)] out string? blobName)
    {
        try
        {
            blobName = message.ToObjectFromJson<BlobRef>().BlobName;
            return blobName != null;
        }
        catch
        {
            blobName = null;
            return false;
        }
    }

    record BlobRef([property: JsonPropertyName("__MSQ_QUEUE_BLOBNAME__")] string BlobName);
}
