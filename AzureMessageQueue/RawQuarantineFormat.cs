namespace AzureMessageQueue;

public sealed class RawQuarantineFormat : IQuarantineFormat
{
    public static RawQuarantineFormat Instance { get; } = new();

    public BinaryData Wrap(BinaryData message, string originQueue) => message;

    public BinaryData Unwrap(BinaryData quarantined) => quarantined;
}
