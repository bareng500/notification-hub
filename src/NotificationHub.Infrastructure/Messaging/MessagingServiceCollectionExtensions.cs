using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Messaging;
using NotificationHub.Infrastructure.Messaging.Kafka;
using NotificationHub.Infrastructure.Messaging.RabbitMq;

namespace NotificationHub.Infrastructure.Messaging;

public enum MessagingTransport
{
    RabbitMq,
    Kafka
}

public static class MessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers the broker selected by <c>Messaging:Transport</c> ("RabbitMq" | "Kafka").
    /// Application code only depends on <see cref="IMessagePublisher"/>, <see cref="IMessageConsumer"/> and
    /// <see cref="IDeadLetterManager"/>, so switching brokers is a configuration change.
    /// </summary>
    public static IServiceCollection AddNotificationMessaging(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<RetryOptions>()
            .Bind(configuration.GetSection(RetryOptions.SectionName))
            .Validate(o => o.EffectiveDelays.All(d => d >= TimeSpan.FromSeconds(1)), "Retry delays must be at least 1 second.")
            .Validate(o => o.EffectiveDelays.Count <= 20, "At most 20 retry hops are supported.")
            .ValidateOnStart();

        var transport = configuration.GetValue("Messaging:Transport", MessagingTransport.RabbitMq);
        switch (transport)
        {
            case MessagingTransport.RabbitMq:
                services.AddOptions<RabbitMqOptions>().Bind(configuration.GetSection(RabbitMqOptions.SectionName));
                services.AddSingleton<RabbitMqConnectionProvider>();
                services.AddSingleton<RabbitMqTopology>();
                services.AddSingleton<RabbitMqMessagePublisher>();
                services.AddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<RabbitMqMessagePublisher>());
                services.AddSingleton<IMessageConsumer, RabbitMqMessageConsumer>();
                services.AddSingleton<IDeadLetterManager, RabbitMqDeadLetterManager>();
                services.AddSingleton<IBrokerHealthProbe, RabbitMqHealthProbe>();
                break;

            case MessagingTransport.Kafka:
                services.AddOptions<KafkaOptions>().Bind(configuration.GetSection(KafkaOptions.SectionName));
                services.AddSingleton<KafkaClientFactory>();
                services.AddSingleton<KafkaTopology>();
                services.AddSingleton<KafkaMessagePublisher>();
                services.AddSingleton<IMessagePublisher>(sp => sp.GetRequiredService<KafkaMessagePublisher>());
                services.AddSingleton<IMessageConsumer, KafkaMessageConsumer>();
                services.AddSingleton<IDeadLetterManager, KafkaDeadLetterManager>();
                services.AddSingleton<IBrokerHealthProbe, KafkaHealthProbe>();
                break;

            default:
                throw new InvalidOperationException($"Unsupported messaging transport '{transport}'.");
        }

        services.AddHealthChecks().AddCheck<BrokerHealthCheck>("broker", tags: ["ready"]);
        return services;
    }

    /// <summary>Hosts a long-running consumer for <paramref name="channel"/> in this process.</summary>
    public static IServiceCollection AddChannelWorker(this IServiceCollection services, NotificationChannel channel)
    {
        services.AddHostedService(sp => new ChannelWorkerService(
            channel,
            sp.GetRequiredService<IMessageConsumer>(),
            sp.GetRequiredService<ILogger<ChannelWorkerService>>()));
        return services;
    }
}

public sealed class ChannelWorkerService(
    NotificationChannel channel,
    IMessageConsumer consumer,
    ILogger<ChannelWorkerService> logger) : BackgroundService
{
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        await Task.Yield();
        logger.LogInformation("{Channel} worker starting", channel);
        await consumer.RunAsync(channel, stoppingToken);
        logger.LogInformation("{Channel} worker stopped", channel);
    }
}

internal sealed class BrokerHealthCheck(IBrokerHealthProbe probe) : IHealthCheck
{
    public async Task<HealthCheckResult> CheckHealthAsync(HealthCheckContext context, CancellationToken cancellationToken = default)
    {
        try
        {
            var (healthy, detail) = await probe.CheckAsync(cancellationToken);
            var data = new Dictionary<string, object> { ["transport"] = probe.Transport };
            return healthy
                ? HealthCheckResult.Healthy(detail, data)
                : HealthCheckResult.Unhealthy(detail, data: data);
        }
        catch (Exception ex)
        {
            return HealthCheckResult.Unhealthy($"{probe.Transport} unreachable: {ex.Message}", ex);
        }
    }
}
