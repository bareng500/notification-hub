using System.Text.Json;
using NotificationHub.Contracts;

namespace NotificationHub.Core.Domain;

/// <summary>
/// Transactional outbox record. Written in the same database transaction as the <see cref="Notification"/>
/// and relayed to the broker asynchronously, which guarantees "accepted ⇒ eventually published"
/// even if the broker is down when the API call happens.
/// </summary>
public sealed class OutboxMessage
{
    private OutboxMessage() { } // EF Core

    public Guid Id { get; private set; }
    public Guid NotificationId { get; private set; }
    public NotificationChannel Channel { get; private set; }
    public string MessageType { get; private set; } = default!;
    public string Payload { get; private set; } = default!;
    public string Headers { get; private set; } = "{}";
    public DateTimeOffset CreatedAt { get; private set; }
    public DateTimeOffset AvailableAt { get; private set; }
    public DateTimeOffset? ProcessedAt { get; private set; }
    public int PublishAttempts { get; private set; }
    public string? LastError { get; private set; }

    public static OutboxMessage Create(
        Notification notification,
        NotificationMessage message,
        IReadOnlyDictionary<string, string> headers,
        DateTimeOffset now) => new()
        {
            Id = Guid.CreateVersion7(now),
            NotificationId = notification.Id,
            Channel = notification.Channel,
            MessageType = NotificationMessage.MessageType,
            Payload = JsonSerializer.Serialize(message, NotificationJson.Options),
            Headers = JsonSerializer.Serialize(headers),
            CreatedAt = now,
            AvailableAt = notification.ScheduledAt is { } due && due > now ? due : now
        };

    public IReadOnlyDictionary<string, string> GetHeaders() =>
        JsonSerializer.Deserialize<Dictionary<string, string>>(Headers) ?? [];

    public void MarkPublished(DateTimeOffset now)
    {
        ProcessedAt = now;
        PublishAttempts++;
        LastError = null;
    }

    public void MarkPublishFailed(string error, DateTimeOffset retryAt)
    {
        PublishAttempts++;
        LastError = error.Truncate(2000);
        AvailableAt = retryAt;
    }
}
