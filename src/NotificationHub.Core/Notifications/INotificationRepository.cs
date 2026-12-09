using NotificationHub.Contracts;
using NotificationHub.Core.Domain;

namespace NotificationHub.Core.Notifications;

public sealed record NotificationQuery(
    string? ClientId,
    NotificationStatus? Status,
    NotificationChannel? Channel,
    string? Recipient,
    string? CorrelationId,
    DateTimeOffset? CreatedFrom,
    DateTimeOffset? CreatedTo,
    int Page = 1,
    int PageSize = 50);

public sealed record PagedResult<T>(IReadOnlyList<T> Items, int Page, int PageSize, long TotalCount);

/// <summary>Write/read side used by the API.</summary>
public interface INotificationRepository
{
    Task<Notification?> FindAsync(Guid id, bool includeAttempts, CancellationToken cancellationToken);

    Task<Notification?> FindByIdempotencyKeyAsync(string clientId, string idempotencyKey, CancellationToken cancellationToken);

    Task<PagedResult<Notification>> SearchAsync(NotificationQuery query, CancellationToken cancellationToken);

    /// <summary>
    /// Persists the notification and its outbox record in ONE transaction.
    /// Throws <see cref="DuplicateIdempotencyKeyException"/> on an idempotency-key race.
    /// </summary>
    Task AddAsync(Notification notification, OutboxMessage outboxMessage, CancellationToken cancellationToken);

    /// <summary>Atomically cancels a notification if it is still in a cancellable state.</summary>
    Task<bool> TryCancelAsync(Guid id, DateTimeOffset now, CancellationToken cancellationToken);

    /// <summary>Persists changes of a tracked notification together with a new outbox record.</summary>
    Task SaveWithOutboxAsync(Notification notification, OutboxMessage outboxMessage, CancellationToken cancellationToken);
}

/// <summary>Atomic state transitions used by the workers (no read-modify-write races between replicas).</summary>
public interface INotificationStateStore
{
    /// <summary>
    /// Claims the notification for delivery (status → Processing) unless it is final (Sent/Cancelled) or
    /// currently leased by another worker. The lease protects against two replicas sending the same
    /// notification concurrently after a broker redelivery; it expires so a crashed worker never blocks it forever.
    /// </summary>
    Task<ClaimResult> TryBeginAttemptAsync(Guid notificationId, int attempt, DateTimeOffset now, CancellationToken cancellationToken);

    Task MarkSentAsync(
        Guid notificationId,
        DeliveryAttemptRecord attempt,
        string? providerMessageId,
        DateTimeOffset sentAt,
        CancellationToken cancellationToken);

    Task RecordFailedAttemptAsync(Guid notificationId, DeliveryAttemptRecord attempt, CancellationToken cancellationToken);

    Task MarkRetryingAsync(Guid notificationId, DateTimeOffset nextAttemptAt, CancellationToken cancellationToken);

    Task MarkDeadLetteredAsync(Guid notificationId, string reason, DateTimeOffset now, CancellationToken cancellationToken);

    Task MarkQueuedAsync(IReadOnlyCollection<Guid> notificationIds, DateTimeOffset now, CancellationToken cancellationToken);
}

public enum ClaimResult
{
    /// <summary>This worker owns the attempt.</summary>
    Claimed,

    /// <summary>Sent, cancelled or unknown — acknowledge and drop the message.</summary>
    AlreadyCompleted,

    /// <summary>Another worker holds a live lease — retry later.</summary>
    InProgressElsewhere
}

public sealed record DeliveryAttemptRecord(
    int AttemptNumber,
    string? Provider,
    bool Succeeded,
    bool IsTransient,
    string? ErrorCode,
    string? Error,
    TimeSpan Duration,
    DateTimeOffset StartedAt);
