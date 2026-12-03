using Azure.Core;

namespace AzureMessageQueue;

public sealed record TransportOptions
{
    public static TransportOptions Default { get; } = new()
    {
        NetworkTimeout = TimeSpan.FromSeconds(100),
        MaxRetries = 5,
        RetryDelay = TimeSpan.FromSeconds(0.8),
        MaxRetryDelay = TimeSpan.FromMinutes(1),
        RetryMode = RetryMode.Exponential,
    };

    public required TimeSpan NetworkTimeout { get; init; }
    public required int MaxRetries { get; init; }
    public required TimeSpan RetryDelay { get; init; }
    public required TimeSpan MaxRetryDelay { get; init; }
    public required RetryMode RetryMode { get; init; }

    internal T Apply<T>(T clientOptions) where T : ClientOptions
    {
        clientOptions.Retry.NetworkTimeout = NetworkTimeout;
        clientOptions.Retry.MaxRetries = MaxRetries;
        clientOptions.Retry.Delay = RetryDelay;
        clientOptions.Retry.MaxDelay = MaxRetryDelay;
        clientOptions.Retry.Mode = RetryMode;
        return clientOptions;
    }
}
