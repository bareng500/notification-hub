namespace NotificationHub.Core.Domain;

/// <summary>Immutable audit record of a single delivery attempt against a provider.</summary>
public sealed class DeliveryAttempt
{
    private DeliveryAttempt() { } // EF Core

    public Guid Id { get; private set; }
    public Guid NotificationId { get; private set; }
    public int AttemptNumber { get; private set; }
    public string? Provider { get; private set; }
    public bool Succeeded { get; private set; }
    public bool IsTransient { get; private set; }
    public string? ErrorCode { get; private set; }
    public string? Error { get; private set; }
    public long DurationMs { get; private set; }
    public DateTimeOffset StartedAt { get; private set; }

    public static DeliveryAttempt Create(
        Guid notificationId,
        int attemptNumber,
        string? provider,
        bool succeeded,
        bool isTransient,
        string? errorCode,
        string? error,
        TimeSpan duration,
        DateTimeOffset startedAt) => new()
        {
            Id = Guid.CreateVersion7(startedAt),
            NotificationId = notificationId,
            AttemptNumber = attemptNumber,
            Provider = provider,
            Succeeded = succeeded,
            IsTransient = isTransient,
            ErrorCode = errorCode.Truncate(100),
            Error = error.Truncate(2000),
            DurationMs = (long)duration.TotalMilliseconds,
            StartedAt = startedAt
        };
}
