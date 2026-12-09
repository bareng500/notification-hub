namespace NotificationHub.Contracts;

/// <summary>Transport-agnostic message header names (used for both RabbitMQ and Kafka).</summary>
public static class MessageHeaders
{
    public const string MessageId = "x-message-id";
    public const string MessageType = "x-message-type";
    public const string NotificationId = "x-notification-id";
    public const string Channel = "x-channel";
    public const string ClientId = "x-client-id";
    public const string CorrelationId = "x-correlation-id";

    /// <summary>1-based delivery attempt number across all retry hops.</summary>
    public const string Attempt = "x-attempt";
    public const string FirstAttemptAt = "x-first-attempt-at";
    public const string LastError = "x-last-error";
    public const string LastErrorCode = "x-last-error-code";

    /// <summary>Unix epoch (ms) before which a retry message must not be processed (Kafka retry topics).</summary>
    public const string NotBefore = "x-not-before";

    public const string DeadLetterReason = "x-dead-letter-reason";
    public const string DeadLetteredAt = "x-dead-lettered-at";
    public const string ReplayedAt = "x-replayed-at";

    /// <summary>W3C trace context propagation.</summary>
    public const string TraceParent = "traceparent";
    public const string TraceState = "tracestate";
}
