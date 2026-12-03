using System.Diagnostics.CodeAnalysis;

namespace AzureMessageQueue;

public sealed record OverflowOptions
{
    public static OverflowOptions Default { get; } = new()
    {
        ContainerName = queue => $"overflow-{queue}",
        MaxInlineMessageBytes = 48 * 1024,
        Format = BlobNameOverflowFormat.Instance,
    };

    public required Func<string, string> ContainerName { get; init; }
    /// <summary>
    /// Serialized bytes (before Base64) above which a message is offloaded to blob storage.
    /// Must be at most 49,152 with Base64 encoding (Azure's message limit is 64 KiB), or 65,536 with no encoding.
    /// </summary>
    public required int MaxInlineMessageBytes { get; init; }
    public required IOverflowFormat Format { get; init; }
}

public interface IOverflowFormat
{
    string NewBlobName();

    /// <summary>Builds the queue message body that refers to the blob. Must be the inverse of <see cref="TryReadPointer"/>.</summary>
    BinaryData Pointer(string container, string blobName);

    /// <summary>
    /// Runs on every received payload, including ordinary messages that are not pointers, so it must return false rather than throw.
    /// </summary>
    bool TryReadPointer(BinaryData message, [NotNullWhen(true)] out string? blobName);
}
