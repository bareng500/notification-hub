using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using NotificationHub.Core.Delivery;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Messaging;
using NotificationHub.Core.Notifications;
using NotificationHub.Core.Templates;

namespace NotificationHub.Core;

public static class DependencyInjection
{
    /// <summary>Use cases shared by the API (accept side).</summary>
    public static IServiceCollection AddNotificationCore(this IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<NotificationMetrics>();
        services.TryAddSingleton<RetryPolicy>();
        services.TryAddScoped<NotificationService>();
        services.TryAddScoped<TemplateService>();
        return services;
    }

    /// <summary>Delivery pipeline shared by all channel workers.</summary>
    public static IServiceCollection AddNotificationDeliveryPipeline(this IServiceCollection services)
    {
        services.AddNotificationCore();
        services.TryAddSingleton<InboundMessageProcessor>();
        services.TryAddScoped<IInboundMessageHandler, NotificationDeliveryHandler>();
        return services;
    }
}
