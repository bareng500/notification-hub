using NotificationHub.Contracts;

namespace NotificationHub.Core.Domain;

/// <summary>Aggregate root representing one notification addressed to one recipient on one channel.</summary>
public sealed class Notification
{
    private readonly List<DeliveryAttempt> _attempts = [];

    private Notification() { } // EF Core

    public Guid Id { get; private set; }
    public string ClientId { get; private set; } = default!;
    public NotificationChannel Channel { get; private set; }
    public string RecipientAddress { get; private set; } = default!;
    public string? RecipientName { get; private set; }

    public string? TemplateKey { get; private set; }
    public Guid? TemplateId { get; private set; }
    public int? TemplateVersion { get; private set; }
    public string? Locale { get; private set; }

    public string? Subject { get; private set; }
    public string? Body { get; private set; }
    public string? HtmlBody { get; private set; }

    /// <summary>Template model as raw JSON (jsonb).</summary>
    public string? Data { get; private set; }

    /// <summary>Caller supplied key/value metadata as raw JSON (jsonb).</summary>
    public string? Metadata { get; private set; }

    public string? Sender { get; private set; }
    public string? IdempotencyKey { get; private set; }
    public string? CorrelationId { get; private set; }

    public NotificationStatus Status { get; private set; }
    public int AttemptCount { get; private set; }
    public string? LastError { get; private set; }
    public string? Provider { get; private set; }
    public string? ProviderMessageId { get; private set; }

    public DateTimeOffset CreatedAt { get; private set; }
    public DateTimeOffset UpdatedAt { get; private set; }
    public DateTimeOffset? ScheduledAt { get; private set; }
    public DateTimeOffset? QueuedAt { get; private set; }
    public DateTimeOffset? NextAttemptAt { get; private set; }
    public DateTimeOffset? SentAt { get; private set; }

    public IReadOnlyCollection<DeliveryAttempt> Attempts => _attempts;

    public static Notification Create(
        string clientId,
        NotificationChannel channel,
        Recipient recipient,
        NotificationTemplate? template,
        NotificationContent? content,
        string? dataJson,
        string? metadataJson,
        string? sender,
        string? locale,
        DateTimeOffset? scheduledAt,
        string? idempotencyKey,
        string? correlationId,
        DateTimeOffset now)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(clientId);
        ArgumentNullException.ThrowIfNull(recipient);
        if (template is null && content is null)
        {
            throw new ArgumentException("Either a template or inline content is required.");
        }

        // PostgreSQL timestamptz only accepts UTC offsets.
        var scheduledUtc = scheduledAt?.ToUniversalTime();
        var isScheduled = scheduledUtc is { } due && due > now;

        return new Notification
        {
            Id = Guid.CreateVersion7(now),
            ClientId = clientId,
            Channel = channel,
            RecipientAddress = recipient.Address.Trim(),
            RecipientName = recipient.Name,
            TemplateKey = template?.Key,
            TemplateId = template?.Id,
            TemplateVersion = template?.Version,
            Locale = template?.Locale ?? locale,
            Subject = template is null ? content?.Subject : null,
            Body = template is null ? content?.Body : null,
            HtmlBody = template is null ? content?.HtmlBody : null,
            Data = dataJson,
            Metadata = metadataJson,
            Sender = sender,
            IdempotencyKey = idempotencyKey,
            CorrelationId = correlationId,
            Status = isScheduled ? NotificationStatus.Scheduled : NotificationStatus.Accepted,
            ScheduledAt = isScheduled ? scheduledUtc : null,
            CreatedAt = now,
            UpdatedAt = now
        };
    }

    /// <summary>Moves a dead-lettered notification back into the pipeline (manual resend).</summary>
    public void PrepareForResend(DateTimeOffset now)
    {
        if (Status != NotificationStatus.DeadLettered)
        {
            throw new InvalidNotificationStateException(
                $"Only dead-lettered notifications can be resent. Current status is '{Status}'.");
        }

        Status = NotificationStatus.Accepted;
        LastError = null;
        NextAttemptAt = null;
        UpdatedAt = now;
    }
}
