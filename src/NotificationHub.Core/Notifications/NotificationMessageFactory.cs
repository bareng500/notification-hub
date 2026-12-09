using System.Diagnostics;
using System.Text.Json;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Domain;

namespace NotificationHub.Core.Notifications;

public static class NotificationMessageFactory
{
    /// <summary>Builds the self-contained broker message from the persisted aggregate.</summary>
    public static NotificationMessage ToMessage(this Notification notification) => new()
    {
        NotificationId = notification.Id,
        Channel = notification.Channel,
        ClientId = notification.ClientId,
        Recipient = new Recipient(notification.RecipientAddress, notification.RecipientName),
        Template = notification.TemplateId is { } templateId
            ? new TemplateReference(
                templateId,
                notification.TemplateKey!,
                notification.TemplateVersion.GetValueOrDefault(),
                notification.Locale ?? string.Empty)
            : null,
        Content = notification.TemplateId is null && notification.Body is not null
            ? new NotificationContent(notification.Subject, notification.Body, notification.HtmlBody)
            : null,
        Data = ParseJson(notification.Data),
        Metadata = notification.Metadata is null
            ? null
            : JsonSerializer.Deserialize<Dictionary<string, string>>(notification.Metadata),
        Sender = notification.Sender,
        Locale = notification.Locale,
        CorrelationId = notification.CorrelationId,
        CreatedAt = notification.CreatedAt
    };

    /// <summary>Transport headers captured at accept time (incl. the caller's W3C trace context).</summary>
    public static Dictionary<string, string> CreateHeaders(Notification notification, Activity? activity)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.MessageType] = NotificationMessage.MessageType,
            [MessageHeaders.NotificationId] = notification.Id.ToString(),
            [MessageHeaders.Channel] = notification.Channel.ToRoutingKey(),
            [MessageHeaders.ClientId] = notification.ClientId,
            [MessageHeaders.Attempt] = "1"
        };

        if (!string.IsNullOrEmpty(notification.CorrelationId))
        {
            headers[MessageHeaders.CorrelationId] = notification.CorrelationId;
        }

        TraceContextPropagation.Inject(activity, headers);
        return headers;
    }

    private static JsonElement? ParseJson(string? json)
    {
        if (string.IsNullOrWhiteSpace(json))
        {
            return null;
        }

        using var document = JsonDocument.Parse(json);
        return document.RootElement.Clone();
    }
}
