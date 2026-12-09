using NotificationHub.Contracts;

namespace NotificationHub.Core.Messaging;

/// <summary>A message ready to be written to the broker.</summary>
/// <param name="PartitionKey">Ordering key (Kafka message key). The notification id is used so retries stay ordered per notification.</param>
public sealed record OutboundMessage(
    string MessageId,
    NotificationChannel Channel,
    string PartitionKey,
    ReadOnlyMemory<byte> Body,
    IReadOnlyDictionary<string, string> Headers);

/// <summary>Publishes to the main destination of a channel and waits for the broker's acknowledgement.</summary>
public interface IMessagePublisher
{
    Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken);
}

/// <summary>
/// Long-running consumer for one channel. Implementations own the transport-specific retry and dead-letter topology
/// and delegate the actual work to <see cref="InboundMessageProcessor"/>.
/// </summary>
public interface IMessageConsumer
{
    Task RunAsync(NotificationChannel channel, CancellationToken cancellationToken);
}

public sealed record DeadLetterStats(NotificationChannel Channel, string Destination, long MessageCount);

public sealed record DeadLetterReplayResult(NotificationChannel Channel, int Replayed, IReadOnlyList<Guid> NotificationIds);

/// <summary>Operational access to the dead-letter queue/topic of each channel.</summary>
public interface IDeadLetterManager
{
    Task<DeadLetterStats> GetStatsAsync(NotificationChannel channel, CancellationToken cancellationToken);

    /// <summary>Moves up to <paramref name="maxMessages"/> dead-lettered messages back to the main queue with a fresh attempt counter.</summary>
    Task<DeadLetterReplayResult> ReplayAsync(NotificationChannel channel, int maxMessages, CancellationToken cancellationToken);
}

public interface IBrokerHealthProbe
{
    string Transport { get; }

    Task<(bool Healthy, string? Detail)> CheckAsync(CancellationToken cancellationToken);
}
