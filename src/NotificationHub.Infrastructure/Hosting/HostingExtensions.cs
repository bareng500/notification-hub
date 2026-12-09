using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Diagnostics.HealthChecks;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using NotificationHub.Core;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Notifications;
using NotificationHub.Infrastructure.Messaging;
using NotificationHub.Infrastructure.Outbox;
using NotificationHub.Infrastructure.Persistence;
using NotificationHub.Infrastructure.Templating;
using NotificationHub.Core.Templates;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using OpenTelemetry;
using OpenTelemetry.Logs;
using OpenTelemetry.Metrics;
using OpenTelemetry.Resources;
using OpenTelemetry.Trace;

namespace NotificationHub.Infrastructure.Hosting;

public static class HostingExtensions
{
    /// <summary>
    /// OpenTelemetry traces, metrics and logs. Exported via OTLP when <c>OTEL_EXPORTER_OTLP_ENDPOINT</c> is set
    /// (Jaeger, Grafana Tempo/Loki/Mimir, Prometheus via OTel Collector, Azure Monitor, Datadog, New Relic, Elastic...).
    /// </summary>
    public static TBuilder AddNotificationObservability<TBuilder>(this TBuilder builder, string serviceName)
        where TBuilder : IHostApplicationBuilder
    {
        builder.Logging.Configure(o =>
            o.ActivityTrackingOptions = ActivityTrackingOptions.TraceId | ActivityTrackingOptions.SpanId);
        builder.Logging.AddOpenTelemetry(o =>
        {
            o.IncludeFormattedMessage = true;
            o.IncludeScopes = true;
        });

        var version = typeof(HostingExtensions).Assembly.GetName().Version?.ToString() ?? "1.0.0";
        var otel = builder.Services.AddOpenTelemetry()
            .ConfigureResource(resource => resource.AddService(
                serviceName: serviceName,
                serviceNamespace: "notification-hub",
                serviceVersion: version,
                serviceInstanceId: Environment.MachineName))
            .WithTracing(tracing => tracing
                .AddSource(NotificationTelemetry.ActivitySourceName)
                .AddAspNetCoreInstrumentation(o => o.Filter = ctx => !ctx.Request.Path.StartsWithSegments("/health"))
                .AddHttpClientInstrumentation())
            .WithMetrics(metrics => metrics
                .AddMeter(NotificationMetrics.MeterName)
                .AddAspNetCoreInstrumentation()
                .AddHttpClientInstrumentation()
                .AddRuntimeInstrumentation());

        if (!string.IsNullOrWhiteSpace(builder.Configuration["OTEL_EXPORTER_OTLP_ENDPOINT"]))
        {
            otel.UseOtlpExporter();
        }

        return builder;
    }

    /// <summary>Kubernetes-style probes: /health/live (process up) and /health/ready (database + broker).</summary>
    public static WebApplication MapNotificationHealthEndpoints(this WebApplication app)
    {
        app.MapHealthChecks("/health/live", new HealthCheckOptions { Predicate = _ => false }).AllowAnonymous();
        app.MapHealthChecks("/health/ready", new HealthCheckOptions
        {
            Predicate = check => check.Tags.Contains("ready"),
            ResponseWriter = WriteHealthReportAsync
        }).AllowAnonymous();
        return app;
    }

    private static Task WriteHealthReportAsync(HttpContext context, HealthReport report) =>
        context.Response.WriteAsJsonAsync(new
        {
            status = report.Status.ToString(),
            durationMs = Math.Round(report.TotalDuration.TotalMilliseconds, 1),
            checks = report.Entries.Select(entry => new
            {
                name = entry.Key,
                status = entry.Value.Status.ToString(),
                description = entry.Value.Description,
                durationMs = Math.Round(entry.Value.Duration.TotalMilliseconds, 1)
            })
        });
}

public static class InfrastructureServiceCollectionExtensions
{
    /// <summary>PostgreSQL persistence (EF Core + Npgsql) and the Notifications options.</summary>
    public static IServiceCollection AddNotificationPersistence(this IServiceCollection services, IConfiguration configuration)
    {
        var connectionString = configuration.GetConnectionString("Notifications");
        if (string.IsNullOrWhiteSpace(connectionString))
        {
            throw new InvalidOperationException(
                "ConnectionStrings:Notifications is not configured. Provide it via the environment variable " +
                "'ConnectionStrings__Notifications', 'dotnet user-secrets' or your secret store (e.g. Azure Key Vault).");
        }

        services.AddDbContext<NotificationDbContext>(options => options.UseNpgsql(connectionString, npgsql =>
        {
            npgsql.EnableRetryOnFailure(maxRetryCount: 5);
            npgsql.MigrationsHistoryTable("__ef_migrations_history", NotificationDbContext.Schema);
        }));

        services.AddOptions<DatabaseOptions>().Bind(configuration.GetSection(DatabaseOptions.SectionName));
        services.AddOptions<NotificationOptions>()
            .Bind(configuration.GetSection(NotificationOptions.SectionName))
            .Validate(o => LocaleNames.IsValid(o.DefaultLocale), "Notifications:DefaultLocale must be a valid BCP-47 tag.")
            .ValidateOnStart();

        services.TryAddSingleton(TimeProvider.System);
        services.AddMemoryCache();
        services.AddScoped<INotificationRepository, EfNotificationRepository>();
        services.AddScoped<INotificationStateStore, EfNotificationStateStore>();
        services.AddScoped<ITemplateRepository, EfTemplateRepository>();

        services.AddHealthChecks().AddDbContextCheck<NotificationDbContext>("database", tags: ["ready"]);
        return services;
    }

    public static IServiceCollection AddNotificationTemplating(this IServiceCollection services)
    {
        services.AddMemoryCache();
        services.TryAddSingleton<ITemplateRenderer, ScribanTemplateRenderer>();
        return services;
    }

    /// <summary>Background relay from the transactional outbox to the broker.</summary>
    public static IServiceCollection AddOutboxRelay(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<OutboxOptions>().Bind(configuration.GetSection(OutboxOptions.SectionName));
        services.AddHostedService<OutboxRelayService>();
        return services;
    }
}
