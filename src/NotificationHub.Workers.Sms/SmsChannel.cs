using Microsoft.Extensions.Http.Resilience;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Delivery;
using NotificationHub.Workers.Sms.Providers;

namespace NotificationHub.Workers.Sms;

public sealed class SmsOptions
{
    public const string SectionName = "Sms";

    /// <summary>Default originator (alphanumeric sender id / registered header, or a number).</summary>
    public string DefaultSender { get; set; } = "NOTIFY";

    /// <summary>Originators a caller may request via the <c>sender</c> override. Empty = overrides are rejected.</summary>
    public List<string> AllowedSenders { get; set; } = [];

    /// <summary>Hard limit (characters) after rendering; ~10 concatenated segments.</summary>
    public int MaxLength { get; set; } = 1600;

    /// <summary>Ordered provider chain, e.g. ["Netgsm", "Twilio"] = Netgsm with Twilio fail-over.</summary>
    public ProviderChainOptions Chain { get; set; } = new();

    public TwilioOptions Twilio { get; set; } = new();
    public NetgsmOptions Netgsm { get; set; } = new();
    public VonageOptions Vonage { get; set; } = new();
}

/// <param name="To">E.164 phone number, e.g. "+90..." (providers adapt the format they need).</param>
public sealed record SmsMessage(Guid NotificationId, string To, string Sender, string Body, string? CorrelationId);

public sealed class SmsChannelSender(ProviderChain<SmsMessage> chain, IOptions<SmsOptions> options) : IChannelSender
{
    public NotificationChannel Channel => NotificationChannel.Sms;

    public Task<DeliveryReceipt> SendAsync(DeliveryRequest request, CancellationToken cancellationToken)
    {
        var settings = options.Value;
        var body = request.Content.TextBody.Trim();

        if (body.Length == 0)
        {
            throw DeliveryException.Permanent("sms", "SMS body is empty after rendering.", "empty_body");
        }

        if (body.Length > settings.MaxLength)
        {
            throw DeliveryException.Permanent("sms", $"SMS body is {body.Length} characters (max {settings.MaxLength}).", "sms_too_long");
        }

        var sender = settings.DefaultSender;
        if (!string.IsNullOrWhiteSpace(request.Sender))
        {
            if (!settings.AllowedSenders.Contains(request.Sender, StringComparer.OrdinalIgnoreCase))
            {
                throw DeliveryException.Permanent("sms", $"Sender '{request.Sender}' is not allowed.", "sender_not_allowed");
            }

            sender = request.Sender;
        }

        return chain.SendAsync(
            new SmsMessage(request.NotificationId, request.Recipient.Address, sender, body, request.CorrelationId),
            cancellationToken);
    }
}

public static class SmsServiceCollectionExtensions
{
    public static IServiceCollection AddSmsChannel(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<SmsOptions>()
            .Bind(configuration.GetSection(SmsOptions.SectionName))
            .Validate(o => !string.IsNullOrWhiteSpace(o.DefaultSender), "Sms:DefaultSender is required.")
            .ValidateOnStart();

        services.AddSingleton<IDeliveryProvider<SmsMessage>, TwilioSmsProvider>();
        services.AddSingleton<IDeliveryProvider<SmsMessage>, NetgsmSmsProvider>();
        services.AddSingleton<IDeliveryProvider<SmsMessage>, VonageSmsProvider>();
        services.AddSingleton<IDeliveryProvider<SmsMessage>, LogSmsProvider>();

        services.AddHttpClient(TwilioSmsProvider.HttpClientName, (sp, client) =>
                client.BaseAddress = new Uri(sp.GetRequiredService<IOptions<SmsOptions>>().Value.Twilio.BaseUrl))
            .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());

        services.AddHttpClient(NetgsmSmsProvider.HttpClientName, (sp, client) =>
                client.BaseAddress = new Uri(sp.GetRequiredService<IOptions<SmsOptions>>().Value.Netgsm.BaseUrl))
            .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());

        services.AddHttpClient(VonageSmsProvider.HttpClientName, (sp, client) =>
                client.BaseAddress = new Uri(sp.GetRequiredService<IOptions<SmsOptions>>().Value.Vonage.BaseUrl))
            .AddStandardResilienceHandler(o => o.Retry.DisableForUnsafeHttpMethods());

        services.AddSingleton(sp => new ProviderChain<SmsMessage>(
            sp.GetServices<IDeliveryProvider<SmsMessage>>(),
            sp.GetRequiredService<IOptions<SmsOptions>>().Value.Chain,
            sp.GetRequiredService<ILoggerFactory>().CreateLogger("NotificationHub.Sms.ProviderChain")));

        services.AddSingleton<IChannelSender, SmsChannelSender>();
        return services;
    }
}
