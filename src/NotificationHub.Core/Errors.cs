using NotificationHub.Contracts;

namespace NotificationHub.Core;

/// <summary>Base type for expected, business-level failures. The API maps them to RFC 9457 problem details.</summary>
public abstract class NotificationHubException(string errorCode, string message, Exception? inner = null)
    : Exception(message, inner)
{
    public string ErrorCode { get; } = errorCode;
}

public sealed class NotificationNotFoundException(Guid id)
    : NotificationHubException("notification_not_found", $"Notification '{id}' was not found.");

public sealed class InvalidNotificationStateException(string message)
    : NotificationHubException("invalid_notification_state", message);

public sealed class TemplateNotFoundException(string key, NotificationChannel channel, string? locale)
    : NotificationHubException(
        "template_not_found",
        $"No active '{channel}' template with key '{key}' exists for locale '{locale ?? "default"}' (or its fallbacks).");

public sealed class TemplateValidationException(IReadOnlyList<string> errors)
    : NotificationHubException("template_invalid", "Template is invalid: " + string.Join("; ", errors))
{
    public IReadOnlyList<string> Errors { get; } = errors;
}

public sealed class TemplateRenderException(string message, Exception? inner = null)
    : NotificationHubException("template_render_failed", message, inner);

/// <summary>Raised by the persistence layer when an Idempotency-Key was already used by the same client.</summary>
public sealed class DuplicateIdempotencyKeyException(string clientId, string key, Exception? inner = null)
    : NotificationHubException(
        "duplicate_idempotency_key",
        $"Idempotency key '{key}' was already used by client '{clientId}'.",
        inner);

public static class StringExtensions
{
    public static string? Truncate(this string? value, int maxLength) =>
        value is null || value.Length <= maxLength ? value : value[..maxLength];
}
