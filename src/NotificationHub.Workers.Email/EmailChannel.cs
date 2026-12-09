using System.Net.Mail;
using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Delivery;
using NotificationHub.Workers.Email.Providers;

namespace NotificationHub.Workers.Email;

public sealed class EmailOptions
{
    public const string SectionName = "Email";

    public string FromAddress { get; set; } = "no-reply@example.com";
    public string? FromName { get; set; } = "NotificationHub";
    public string? ReplyTo { get; set; }

    /// <summary>
    /// Domains a caller may use in the per-notification <c>sender</c> override (anti-spoofing).
    /// Empty = overrides are rejected and <see cref="FromAddress"/> is always used.
    /// </summary>
    public List<string> AllowedSenderDomains { get; set; } = [];

    /// <summary>Ordered provider chain, e.g. ["SendGrid", "Smtp"] = SendGrid with SMTP fail-over.</summary>
    public ProviderChainOptions Chain { get; set; } = new();

    public SmtpProviderOptions Smtp { get; set; } = new();
    public SendGridProviderOptions SendGrid { get; set; } = new();
    public MailgunProviderOptions Mailgun { get; set; } = new();
}

public sealed record EmailMessage(
    Guid NotificationId,
    string ToAddress,
    string? ToName,
    string FromAddress,
    string? FromName,
    string? ReplyTo,
    string Subject,
    string TextBody,
    string? HtmlBody,
    string? CorrelationId);

/// <summary>Maps a rendered notification to an <see cref="EmailMessage"/> and hands it to the provider chain.</summary>
public sealed class EmailChannelSender(ProviderChain<EmailMessage> chain, IOptions<EmailOptions> options) : IChannelSender
{
    public NotificationChannel Channel => NotificationChannel.Email;

    public Task<DeliveryReceipt> SendAsync(DeliveryRequest request, CancellationToken cancellationToken)
    {
        var settings = options.Value;

        if (string.IsNullOrWhiteSpace(request.Content.Subject))
        {
            throw DeliveryException.Permanent("email", "E-mail subject is empty.", "missing_subject");
        }

        var (fromAddress, fromName) = ResolveSender(request.Sender, settings);

        var message = new EmailMessage(
            request.NotificationId,
            request.Recipient.Address,
            request.Recipient.Name,
            fromAddress,
            fromName,
            settings.ReplyTo,
            request.Content.Subject,
            request.Content.TextBody,
            request.Content.HtmlBody,
            request.CorrelationId);

        return chain.SendAsync(message, cancellationToken);
    }

    private static (string Address, string? Name) ResolveSender(string? requested, EmailOptions settings)
    {
        if (string.IsNullOrWhiteSpace(requested))
        {
            return (settings.FromAddress, settings.FromName);
        }

        if (!MailAddress.TryCreate(requested, out var parsed))
        {
            throw DeliveryException.Permanent("email", $"Sender '{requested}' is not a valid e-mail address.", "invalid_sender");
        }

        if (!settings.AllowedSenderDomains.Contains(parsed.Host, StringComparer.OrdinalIgnoreCase))
        {
            throw DeliveryException.Permanent("email", $"Sender domain '{parsed.Host}' is not allowed.", "sender_not_allowed");
        }

        return (parsed.Address, string.IsNullOrWhiteSpace(parsed.DisplayName) ? settings.FromName : parsed.DisplayName);
    }
}

public static class EmailServiceCollectionExtensions
{
    public static IServiceCollection AddEmailChannel(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<EmailOptions>()
            .Bind(configuration.GetSection(EmailOptions.SectionName))
            .Validate(o => MailAddress.TryCreate(o.FromAddress, out _), "Email:FromAddress must be a valid e-mail address.")
            .ValidateOnStart();

        // Providers are singletons and create HttpClients per call through IHttpClientFactory (DNS-safe).
        services.AddSingleton<IDeliveryProvider<EmailMessage>, SmtpEmailProvider>();
        services.AddSingleton<IDeliveryProvider<EmailMessage>, SendGridEmailProvider>();
        services.AddSingleton<IDeliveryProvider<EmailMessage>, MailgunEmailProvider>();

        services.AddHttpClient(SendGridEmailProvider.HttpClientName, (sp, client) =>
                client.BaseAddress = new Uri(sp.GetRequiredService<IOptions<EmailOptions>>().Value.SendGrid.BaseUrl))
            .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());

        services.AddHttpClient(MailgunEmailProvider.HttpClientName, (sp, client) =>
                client.BaseAddress = new Uri(sp.GetRequiredService<IOptions<EmailOptions>>().Value.Mailgun.BaseUrl))
            .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());

        services.AddSingleton(sp => new ProviderChain<EmailMessage>(
            sp.GetServices<IDeliveryProvider<EmailMessage>>(),
            sp.GetRequiredService<IOptions<EmailOptions>>().Value.Chain,
            sp.GetRequiredService<ILoggerFactory>().CreateLogger("NotificationHub.Email.ProviderChain")));

        services.AddSingleton<IChannelSender, EmailChannelSender>();
        return services;
    }
}
