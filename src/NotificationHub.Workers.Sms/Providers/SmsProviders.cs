using System.Globalization;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Xml.Linq;
using Microsoft.Extensions.Options;
using NotificationHub.Core.Delivery;

namespace NotificationHub.Workers.Sms.Providers;

public sealed class TwilioOptions
{
    public string BaseUrl { get; set; } = "https://api.twilio.com/";
    public string? AccountSid { get; set; }

    /// <summary>Supply via environment variable (Sms__Twilio__AuthToken) or a secret store.</summary>
    public string? AuthToken { get; set; }

    /// <summary>When set, Twilio picks the sender from the Messaging Service (recommended over a fixed From).</summary>
    public string? MessagingServiceSid { get; set; }

    /// <summary>Optional delivery-status webhook.</summary>
    public string? StatusCallbackUrl { get; set; }
}

public sealed class NetgsmOptions
{
    public string BaseUrl { get; set; } = "https://api.netgsm.com.tr/";
    public string? UserCode { get; set; }

    /// <summary>Supply via environment variable (Sms__Netgsm__Password) or a secret store.</summary>
    public string? Password { get; set; }

    /// <summary>Registered SMS header (originator). Falls back to the message sender.</summary>
    public string? MessageHeader { get; set; }
}

public sealed class VonageOptions
{
    public string BaseUrl { get; set; } = "https://rest.nexmo.com/";
    public string? ApiKey { get; set; }

    /// <summary>Supply via environment variable (Sms__Vonage__ApiSecret) or a secret store.</summary>
    public string? ApiSecret { get; set; }
}

internal static class PhoneNumbers
{
    /// <summary>"+90..." → "90..." (format expected by Netgsm and Vonage).</summary>
    public static string Digits(string e164) => e164.Trim().TrimStart('+');

    /// <summary>Masks all but the last two digits for logs (KVKK/GDPR friendly).</summary>
    public static string Mask(string phone) =>
        phone.Length <= 4 ? "****" : string.Concat(phone[..3], new string('*', phone.Length - 5), phone[^2..]);
}

/// <summary>Twilio Programmable Messaging (REST, basic auth AccountSid:AuthToken).</summary>
public sealed class TwilioSmsProvider(IHttpClientFactory httpClientFactory, IOptions<SmsOptions> options) : IDeliveryProvider<SmsMessage>
{
    public const string HttpClientName = "twilio";

    /// <summary>Recipient-level errors: invalid/non-mobile number, unsubscribed (STOP), blocked destination.</summary>
    private static readonly HashSet<int> PermanentErrorCodes = [21211, 21214, 21217, 21407, 21408, 21610, 21612, 21614, 30003, 30005, 30006];

    public string Name => "Twilio";

    public async Task<string?> SendAsync(SmsMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.Twilio;
        if (string.IsNullOrWhiteSpace(settings.AccountSid) || string.IsNullOrWhiteSpace(settings.AuthToken))
        {
            throw DeliveryException.Transient(Name, "Twilio AccountSid/AuthToken are not configured.", "provider_not_configured");
        }

        var form = new List<KeyValuePair<string, string>>
        {
            new("To", message.To),
            new("Body", message.Body)
        };
        form.Add(string.IsNullOrWhiteSpace(settings.MessagingServiceSid)
            ? new("From", message.Sender)
            : new("MessagingServiceSid", settings.MessagingServiceSid));
        if (!string.IsNullOrWhiteSpace(settings.StatusCallbackUrl))
        {
            form.Add(new("StatusCallback", settings.StatusCallbackUrl));
        }

        using var client = httpClientFactory.CreateClient(HttpClientName);
        using var request = new HttpRequestMessage(
            HttpMethod.Post, $"2010-04-01/Accounts/{Uri.EscapeDataString(settings.AccountSid)}/Messages.json")
        {
            Content = new FormUrlEncodedContent(form)
        };
        request.Headers.Authorization = new AuthenticationHeaderValue(
            "Basic", Convert.ToBase64String(Encoding.UTF8.GetBytes($"{settings.AccountSid}:{settings.AuthToken}")));

        using var response = await client.SendAsync(request, cancellationToken);
        var body = await response.Content.ReadAsStringAsync(cancellationToken);

        if (response.IsSuccessStatusCode)
        {
            using var success = JsonDocument.Parse(body);
            return success.RootElement.TryGetProperty("sid", out var sid) ? sid.GetString() : null;
        }

        var errorCode = TryReadErrorCode(body);
        var transient = errorCode is { } code
            ? !PermanentErrorCodes.Contains(code)
            : HttpDeliveryErrors.IsTransient(response.StatusCode);

        throw new DeliveryException(
            $"Twilio responded {(int)response.StatusCode} (code {errorCode?.ToString(CultureInfo.InvariantCulture) ?? "n/a"}): {Truncate(body)}",
            transient,
            errorCode is null ? $"http_{(int)response.StatusCode}" : $"twilio_{errorCode}",
            Name);
    }

    private static int? TryReadErrorCode(string body)
    {
        try
        {
            using var document = JsonDocument.Parse(body);
            return document.RootElement.TryGetProperty("code", out var code) && code.TryGetInt32(out var value) ? value : null;
        }
        catch (JsonException)
        {
            return null;
        }
    }

    private static string Truncate(string value) => value.Length <= 500 ? value : value[..500];
}

/// <summary>
/// Netgsm (Türkiye) XML SMS API. Response: "00 &lt;jobId&gt;" on success, otherwise an error code
/// (20 text error, 30 credentials/IP, 40 header, 50/51 İYS, 70 parameters, 80 send limit, 85 duplicate limit).
/// </summary>
public sealed class NetgsmSmsProvider(IHttpClientFactory httpClientFactory, IOptions<SmsOptions> options) : IDeliveryProvider<SmsMessage>
{
    public const string HttpClientName = "netgsm";

    public string Name => "Netgsm";

    public async Task<string?> SendAsync(SmsMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.Netgsm;
        if (string.IsNullOrWhiteSpace(settings.UserCode) || string.IsNullOrWhiteSpace(settings.Password))
        {
            throw DeliveryException.Transient(Name, "Netgsm credentials are not configured.", "provider_not_configured");
        }

        var document = new XDocument(
            new XDeclaration("1.0", "UTF-8", null),
            new XElement("mainbody",
                new XElement("header",
                    new XElement("company", new XAttribute("dil", "TR"), "Netgsm"),
                    new XElement("usercode", settings.UserCode),
                    new XElement("password", settings.Password),
                    new XElement("type", "1:n"),
                    new XElement("msgheader", settings.MessageHeader ?? message.Sender)),
                new XElement("body",
                    new XElement("msg", new XCData(message.Body)),
                    new XElement("no", PhoneNumbers.Digits(message.To)))));

        using var client = httpClientFactory.CreateClient(HttpClientName);
        using var request = new HttpRequestMessage(HttpMethod.Post, "sms/send/xml")
        {
            Content = new StringContent(document.Declaration + document.ToString(SaveOptions.DisableFormatting), Encoding.UTF8, "text/xml")
        };

        using var response = await client.SendAsync(request, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            throw await HttpDeliveryErrors.FromResponseAsync(Name, response, cancellationToken);
        }

        var text = (await response.Content.ReadAsStringAsync(cancellationToken)).Trim();
        var parts = text.Split(' ', 2, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        var code = parts.Length > 0 ? parts[0] : string.Empty;

        return code switch
        {
            "00" or "01" or "02" => parts.Length > 1 ? parts[1] : null,
            "20" => throw DeliveryException.Permanent(Name, "Netgsm 20: message text is invalid or too long.", "netgsm_20"),
            "50" or "51" => throw DeliveryException.Permanent(Name, $"Netgsm {code}: recipient rejected by İYS (commercial consent).", $"netgsm_{code}"),
            "70" => throw DeliveryException.Permanent(Name, "Netgsm 70: invalid request parameters.", "netgsm_70"),
            "30" => throw DeliveryException.Transient(Name, "Netgsm 30: invalid credentials, API access or IP restriction.", "netgsm_30"),
            "40" => throw DeliveryException.Transient(Name, "Netgsm 40: message header (originator) is not registered.", "netgsm_40"),
            "80" or "85" => throw DeliveryException.Transient(Name, $"Netgsm {code}: sending limit reached.", $"netgsm_{code}"),
            _ => throw DeliveryException.Transient(Name, $"Unexpected Netgsm response '{text}'.", "netgsm_unknown")
        };
    }
}

/// <summary>Vonage (Nexmo) SMS API.</summary>
public sealed class VonageSmsProvider(IHttpClientFactory httpClientFactory, IOptions<SmsOptions> options) : IDeliveryProvider<SmsMessage>
{
    public const string HttpClientName = "vonage";

    /// <summary>2 missing params, 3 invalid params, 6 invalid message, 7 number barred, 12 too long, 22 invalid network, 29 non-whitelisted, 33 deactivated.</summary>
    private static readonly HashSet<string> PermanentStatuses = ["2", "3", "6", "7", "12", "22", "29", "33"];

    public string Name => "Vonage";

    public async Task<string?> SendAsync(SmsMessage message, CancellationToken cancellationToken)
    {
        var settings = options.Value.Vonage;
        if (string.IsNullOrWhiteSpace(settings.ApiKey) || string.IsNullOrWhiteSpace(settings.ApiSecret))
        {
            throw DeliveryException.Transient(Name, "Vonage API key/secret are not configured.", "provider_not_configured");
        }

        var form = new List<KeyValuePair<string, string>>
        {
            new("api_key", settings.ApiKey),
            new("api_secret", settings.ApiSecret),
            new("from", message.Sender),
            new("to", PhoneNumbers.Digits(message.To)),
            new("text", message.Body),
            new("type", message.Body.All(c => c < 128) ? "text" : "unicode"),
            new("client-ref", message.NotificationId.ToString("N"))
        };

        using var client = httpClientFactory.CreateClient(HttpClientName);
        using var request = new HttpRequestMessage(HttpMethod.Post, "sms/json") { Content = new FormUrlEncodedContent(form) };
        using var response = await client.SendAsync(request, cancellationToken);
        if (!response.IsSuccessStatusCode)
        {
            throw await HttpDeliveryErrors.FromResponseAsync(Name, response, cancellationToken);
        }

        await using var stream = await response.Content.ReadAsStreamAsync(cancellationToken);
        using var document = await JsonDocument.ParseAsync(stream, cancellationToken: cancellationToken);

        string? firstMessageId = null;
        foreach (var part in document.RootElement.GetProperty("messages").EnumerateArray())
        {
            var status = part.TryGetProperty("status", out var s) ? s.GetString() ?? "?" : "?";
            if (status != "0")
            {
                var error = part.TryGetProperty("error-text", out var e) ? e.GetString() : null;
                throw new DeliveryException(
                    $"Vonage status {status}: {error}",
                    isTransient: !PermanentStatuses.Contains(status),
                    errorCode: $"vonage_{status}",
                    provider: Name);
            }

            firstMessageId ??= part.TryGetProperty("message-id", out var id) ? id.GetString() : null;
        }

        return firstMessageId;
    }
}

/// <summary>Development provider: logs (masked) instead of sending. Never put it first in a production chain.</summary>
public sealed class LogSmsProvider(ILogger<LogSmsProvider> logger) : IDeliveryProvider<SmsMessage>
{
    public string Name => "Log";

    public Task<string?> SendAsync(SmsMessage message, CancellationToken cancellationToken)
    {
        logger.LogInformation(
            "[DEV SMS] to {To} from {Sender} ({Length} chars) for notification {NotificationId}",
            PhoneNumbers.Mask(message.To), message.Sender, message.Body.Length, message.NotificationId);
        return Task.FromResult<string?>($"log-{Guid.NewGuid():N}");
    }
}
