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
    public required int MaxInlineMessageBytes { get; init; }
    public required IOverflowFormat Format { get; init; }
}

public interface IOverflowFormat
{
    string NewBlobName();
    BinaryData Pointer(string container, string blobName);
    bool TryReadPointer(BinaryData message, [NotNullWhen(true)] out string? blobName);
}
