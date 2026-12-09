using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Microsoft.Extensions.Options;
using MimeKit;
using NotificationHub.Core.Delivery;

namespace NotificationHub.Workers.Email.Providers;

public sealed class SendGridProviderOptions
{
    public string BaseUrl { get; set; } = "https://api.sendgrid.com/";

    /// <summary>Supply via environment variable (Email__SendGrid__ApiKey) or a secret store.</summary>
    public string? ApiKey { get; set; }
}

public sealed class MailgunProviderOptions
{
    /// <summary>https://api.mailgun.net/ (US) or https://api.eu.mailgun.net/ (EU).</summary>
    public string BaseUrl { get; set; } = "https://api.mailgun.net/";

    public string? Domain { get; set; }

    /// <summary>Supply via environment variable (Email__Mailgun__ApiKey) or a secret store.</summary>
    public string? ApiKey { get; set; }
}

/// <summary>SendGrid v3 Mail Send API.</summary>
public sealed class SendGridEmailProvider(IHttpClientFactory httpClientFactory, IOptions<EmailOptions> options)
    : IDeliveryProvider<EmailMessage>
{
    public const string HttpClientName = "sendgrid";

    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web)
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull
    };

    public string Name => "SendGrid";

    public async Task<string?> SendAsync(EmailMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.SendGrid;
        if (string.IsNullOrWhiteSpace(settings.ApiKey))
        {
            throw DeliveryException.Transient(Name, "SendGrid API key is not configured.", "provider_not_configured");
        }

        var content = new List<object> { new { type = "text/plain", value = message.TextBody } };
        if (!string.IsNullOrEmpty(message.HtmlBody))
        {
            content.Add(new { type = "text/html", value = message.HtmlBody });
        }

        var payload = new
        {
            personalizations = new[]
            {
                new
                {
                    to = new[] { new { email = message.ToAddress, name = message.ToName } },
                    custom_args = new Dictionary<string, string> { ["notification_id"] = message.NotificationId.ToString() }
                }
            },
            from = new { email = message.FromAddress, name = message.FromName },
            reply_to = message.ReplyTo is null ? null : new { email = message.ReplyTo, name = (string?)null },
            subject = message.Subject,
            content,
            headers = new Dictionary<string, string> { ["X-Notification-Id"] = message.NotificationId.ToString() }
        };

        using var client = httpClientFactory.CreateClient(HttpClientName);
        using var request = new HttpRequestMessage(HttpMethod.Post, "v3/mail/send")
        {
            Content = JsonContent.Create(payload, options: JsonOptions)
        };
        request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", settings.ApiKey);

        using var response = await client.SendAsync(request, cancellationToken);
        if (response.IsSuccessStatusCode)
        {
            return response.Headers.TryGetValues("X-Message-Id", out var ids) ? ids.FirstOrDefault() : null;
        }

        throw await HttpDeliveryErrors.FromResponseAsync(Name, response, cancellationToken);
    }
}

/// <summary>Mailgun Messages API (form-encoded, HTTP basic auth "api:&lt;key&gt;").</summary>
public sealed class MailgunEmailProvider(IHttpClientFactory httpClientFactory, IOptions<EmailOptions> options)
    : IDeliveryProvider<EmailMessage>
{
    public const string HttpClientName = "mailgun";

    public string Name => "Mailgun";

    public async Task<string?> SendAsync(EmailMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.Mailgun;
        if (string.IsNullOrWhiteSpace(settings.ApiKey) || string.IsNullOrWhiteSpace(settings.Domain))
        {
            throw DeliveryException.Transient(Name, "Mailgun domain/API key is not configured.", "provider_not_configured");
        }

        var form = new List<KeyValuePair<string, string>>
        {
            new("from", new MailboxAddress(message.FromName ?? string.Empty, message.FromAddress).ToString()),
            new("to", new MailboxAddress(message.ToName ?? string.Empty, message.ToAddress).ToString()),
            new("subject", message.Subject),
            new("text", message.TextBody),
            new("v:notification_id", message.NotificationId.ToString()),
            new("h:X-Notification-Id", message.NotificationId.ToString())
        };

        if (!string.IsNullOrEmpty(message.HtmlBody))
        {
            form.Add(new("html", message.HtmlBody));
        }

        if (!string.IsNullOrEmpty(message.ReplyTo))
        {
            form.Add(new("h:Reply-To", message.ReplyTo));
        }

        using var client = httpClientFactory.CreateClient(HttpClientName);
        using var request = new HttpRequestMessage(HttpMethod.Post, $"v3/{Uri.EscapeDataString(settings.Domain)}/messages")
        {
            Content = new FormUrlEncodedContent(form)
        };
        request.Headers.Authorization = new AuthenticationHeaderValue(
            "Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes($"api:{settings.ApiKey}")));

        using var response = await client.SendAsync(request, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            throw await HttpDeliveryErrors.FromResponseAsync(Name, response, cancellationToken);
        }

        await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        using var document = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);
        return document.RootElement.TryGetProperty("id", out var id) ? id.GetString() : null;
    }
}
