using NotificationHub.Contracts;

namespace NotificationHub.Core.Messaging;

/// <summary>Transport-neutral view of a received message.</summary>
public sealed class InboundMessage
{
    public required string MessageId { get; init; }
    public required NotificationChannel Channel { get; init; }
    public required ReadOnlyMemory<byte> Body { get; init; }
    public required IReadOnlyDictionary<string, string> Headers { get; init; }

    /// <summary>1-based attempt number (1 = first delivery, 2 = first retry, ...).</summary>
    public required int Attempt { get; init; }

    /// <summary>True when the broker redelivered the message (e.g. after a consumer crash).</summary>
    public bool Redelivered { get; init; }

    /// <summary>Where the message was read from (queue or topic name), for logs and traces.</summary>
    public required string Source { get; init; }

    public Guid? NotificationId =>
        Headers.TryGetValue(MessageHeaders.NotificationId, out var value) && Guid.TryParse(value, out var id) ? id : null;

    public string? CorrelationId => Headers.GetValueOrDefault(MessageHeaders.CorrelationId);

    public static int ParseAttempt(IReadOnlyDictionary<string, string> headers) =>
        headers.TryGetValue(MessageHeaders.Attempt, out var raw) && int.TryParse(raw, out var attempt) && attempt > 0
            ? attempt
            : 1;
}

public enum HandleOutcome
{
    Succeeded,
    Skipped,
    TransientFailure,
    PermanentFailure
}

public sealed record HandleResult(HandleOutcome Outcome, string? Error = null, string? ErrorCode = null)
{
    public static readonly HandleResult Success = new(HandleOutcome.Succeeded);

    public static HandleResult Skip(string reason) => new(HandleOutcome.Skipped, reason, "skipped");

    public static HandleResult Transient(string error, string errorCode = "transient_error") =>
        new(HandleOutcome.TransientFailure, error, errorCode);

    public static HandleResult Permanent(string error, string errorCode = "permanent_error") =>
        new(HandleOutcome.PermanentFailure, error, errorCode);

    public bool IsFailure => Outcome is HandleOutcome.TransientFailure or HandleOutcome.PermanentFailure;
}

/// <summary>Business handler invoked once per received message (resolved from a fresh DI scope).</summary>
public interface IInboundMessageHandler
{
    Task<HandleResult> HandleAsync(InboundMessage message, CancellationToken cancellationToken);

    Task OnRetryScheduledAsync(InboundMessage message, HandleResult failure, TimeSpan delay, CancellationToken cancellationToken);

    Task OnDeadLetteredAsync(InboundMessage message, string reason, CancellationToken cancellationToken);
}

/// <summary>
/// Transport-specific settlement of a message. Exactly one method is called per delivery.
/// Implementations must never lose a message: if moving it fails, they fall back to a broker-level requeue/nack.
/// </summary>
public interface IMessageSettlement
{
    /// <summary>Acknowledge (success or skip).</summary>
    Task AckAsync(CancellationToken cancellationToken);

    /// <summary>Give the message back to the broker untouched (used on shutdown).</summary>
    Task RequeueAsync(CancellationToken cancellationToken);

    /// <summary>Move to the delayed retry queue/topic for <paramref name="delay"/> with attempt = <paramref name="nextAttempt"/>.</summary>
    Task RetryAsync(TimeSpan delay, int nextAttempt, HandleResult failure, CancellationToken cancellationToken);

    /// <summary>Move to the dead-letter queue/topic with diagnostic headers.</summary>
    Task DeadLetterAsync(string reason, HandleResult failure, CancellationToken cancellationToken);
}
