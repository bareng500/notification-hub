using System.Text.Json;

namespace NotificationHub.Contracts;

/// <summary>Who receives the notification. <see cref="Address"/> is an e-mail address or an E.164 phone number.</summary>
public sealed record Recipient(string Address, string? Name = null);

/// <summary>Inline (template-less) content supplied directly by the caller.</summary>
public sealed record NotificationContent(string? Subject, string Body, string? HtmlBody = null);

/// <summary>Pins the exact, immutable template version that must be used for rendering.</summary>
public sealed record TemplateReference(Guid TemplateId, string Key, int Version, string Locale);

/// <summary>
/// Message published to the broker for every accepted notification (schema version 1).
/// The message is self-contained so workers can render and deliver without calling back into the API.
/// </summary>
public sealed record NotificationMessage
{
    public const string MessageType = "notification.requested.v1";

    public required Guid NotificationId { get; init; }
    public required NotificationChannel Channel { get; init; }
    public required Recipient Recipient { get; init; }
    public required string ClientId { get; init; }

    /// <summary>Template to render. Mutually exclusive with <see cref="Content"/>.</summary>
    public TemplateReference? Template { get; init; }

    /// <summary>Inline content. Mutually exclusive with <see cref="Template"/>.</summary>
    public NotificationContent? Content { get; init; }

    /// <summary>Template model (arbitrary JSON object).</summary>
    public JsonElement? Data { get; init; }

    /// <summary>Optional sender override (e-mail "from" address or SMS originator/header).</summary>
    public string? Sender { get; init; }

    public string? Locale { get; init; }
    public string? CorrelationId { get; init; }
    public IReadOnlyDictionary<string, string>? Metadata { get; init; }
    public required DateTimeOffset CreatedAt { get; init; }
}
