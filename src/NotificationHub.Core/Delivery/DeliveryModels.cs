using System.Net;
using NotificationHub.Contracts;
using NotificationHub.Core.Templates;

namespace NotificationHub.Core.Delivery;

public sealed record DeliveryRequest(
    Guid NotificationId,
    NotificationChannel Channel,
    Recipient Recipient,
    RenderedContent Content,
    string? Sender,
    IReadOnlyDictionary<string, string>? Metadata,
    string? CorrelationId);

public sealed record DeliveryReceipt(string Provider, string? ProviderMessageId);

/// <summary>Channel adapter (one per worker): maps a rendered notification onto a provider chain.</summary>
public interface IChannelSender
{
    NotificationChannel Channel { get; }

    Task<DeliveryReceipt> SendAsync(DeliveryRequest request, CancellationToken cancellationToken);
}

/// <summary>
/// Provider failure. <see cref="IsTransient"/> drives everything downstream:
/// transient → fail over to the next provider, then delayed retry; permanent → straight to the DLQ.
/// </summary>
public sealed class DeliveryException(
    string message,
    bool isTransient,
    string? errorCode = null,
    string? provider = null,
    Exception? inner = null) : Exception(message, inner)
{
    public bool IsTransient { get; } = isTransient;
    public string? ErrorCode { get; } = errorCode;
    public string? Provider { get; } = provider;

    public static DeliveryException Transient(string provider, string message, string? errorCode = null, Exception? inner = null) =>
        new(message, true, errorCode, provider, inner);

    public static DeliveryException Permanent(string provider, string message, string? errorCode = null, Exception? inner = null) =>
        new(message, false, errorCode, provider, inner);
}

public static class HttpDeliveryErrors
{
    /// <summary>
    /// 408/425/429/5xx are retryable. 401/403 are treated as transient too: they indicate a provider-side
    /// credential/account problem (not a recipient problem), so failing over or retrying later is correct.
    /// </summary>
    public static bool IsTransient(HttpStatusCode statusCode) => (int)statusCode switch
    {
        408 or 425 or 429 => true,
        401 or 403 => true,
        >= 500 => true,
        _ => false
    };

    public static async Task<DeliveryException> FromResponseAsync(
        string provider,
        HttpResponseMessage response,
        CancellationToken cancellationToken)
    {
        var body = await response.Content.ReadAsStringAsync(cancellationToken);
        if (body.Length > 1024)
        {
            body = body[..1024];
        }

        return new DeliveryException(
            $"{provider} responded {(int)response.StatusCode} ({response.ReasonPhrase}): {body}",
            IsTransient(response.StatusCode),
            $"http_{(int)response.StatusCode}",
            provider);
    }
}
