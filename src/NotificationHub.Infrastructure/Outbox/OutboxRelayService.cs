using System.Diagnostics;
using System.Text;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Messaging;
using NotificationHub.Core.Notifications;
using NotificationHub.Infrastructure.Persistence;

namespace NotificationHub.Infrastructure.Outbox;

public sealed class OutboxOptions
{
    public const string SectionName = "Outbox";

    /// <summary>Run the relay in this process. Can be disabled to run it in a dedicated deployment.</summary>
    public bool Enabled { get; set; } = true;

    public int BatchSize { get; set; } = 100;
    public TimeSpan PollingInterval { get; set; } = TimeSpan.FromMilliseconds(500);
    public TimeSpan MaxPublishBackoff { get; set; } = TimeSpan.FromMinutes(5);
    public TimeSpan RetentionPeriod { get; set; } = TimeSpan.FromDays(7);
    public TimeSpan CleanupInterval { get; set; } = TimeSpan.FromHours(1);
}

/// <summary>
/// Transactional-outbox relay. Every API replica can run it safely: rows are claimed with
/// <c>FOR UPDATE SKIP LOCKED</c>, so replicas work on disjoint batches without coordination.
/// Scheduled notifications are simply outbox rows whose <c>available_at</c> lies in the future.
/// </summary>
internal sealed class OutboxRelayService(
    IServiceScopeFactory scopeFactory,
    IMessagePublisher publisher,
    IOptions<OutboxOptions> options,
    NotificationMetrics metrics,
    TimeProvider time,
    ILogger<OutboxRelayService> logger) : BackgroundService
{
    private readonly OutboxOptions _options = options.Value;

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            logger.LogInformation("Outbox relay is disabled in this process");
            return;
        }

        logger.LogInformation(
            "Outbox relay started (batch {BatchSize}, polling {PollingInterval})", _options.BatchSize, _options.PollingInterval);

        var lastCleanup = DateTimeOffset.MinValue;
        while (!stoppingToken.IsCancellationRequested)
        {
            var processed = 0;
            try
            {
                processed = await RelayBatchAsync(stoppingToken);

                if (time.GetUtcNow() - lastCleanup >= _options.CleanupInterval)
                {
                    await CleanupAsync(stoppingToken);
                    lastCleanup = time.GetUtcNow();
                }
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Outbox relay iteration failed");
            }

            // Drain back-to-back while there is a backlog; otherwise wait for the next poll.
            if (processed < _options.BatchSize)
            {
                try
                {
                    await Task.Delay(_options.PollingInterval, time, stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task<int> RelayBatchAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();
        var stateStore = scope.ServiceProvider.GetRequiredService<INotificationStateStore>();
        var strategy = db.Database.CreateExecutionStrategy();

        return await strategy.ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);

            var now = time.GetUtcNow();
            var batchSize = _options.BatchSize;
            var batch = await db.OutboxMessages
                .FromSqlInterpolated($"""
                    SELECT * FROM notification.outbox_messages
                    WHERE processed_at IS NULL AND available_at <= {now}
                    ORDER BY available_at
                    LIMIT {batchSize}
                    FOR UPDATE SKIP LOCKED
                    """)
                .ToListAsync(cancellationToken);

            if (batch.Count == 0)
            {
                await transaction.CommitAsync(cancellationToken);
                return 0;
            }

            var published = new List<Guid>(batch.Count);
            foreach (var message in batch)
            {
                try
                {
                    await PublishAsync(message, cancellationToken);
                    message.MarkPublished(time.GetUtcNow());
                    published.Add(message.NotificationId);
                    metrics.Published(message.Channel);
                }
                catch (Exception ex) when (!cancellationToken.IsCancellationRequested)
                {
                    var backoff = Backoff(message.PublishAttempts + 1);
                    message.MarkPublishFailed(ex.Message, time.GetUtcNow() + backoff);
                    metrics.PublishFailed(message.Channel);
                    logger.LogWarning(ex,
                        "Publishing outbox message {OutboxId} (notification {NotificationId}) failed on attempt {Attempt}; next try in {Backoff}",
                        message.Id, message.NotificationId, message.PublishAttempts, backoff);

                    // The broker is most likely unavailable: stop here, the rest stays pending for the next poll.
                    break;
                }
            }

            await db.SaveChangesAsync(cancellationToken);
            await stateStore.MarkQueuedAsync(published, time.GetUtcNow(), cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return published.Count;
        });
    }

    private async Task PublishAsync(OutboxMessage message, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(message.GetHeaders(), StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.MessageId] = message.Id.ToString()
        };

        // Producer span is a child of the original HTTP request span captured at accept time.
        var parent = TraceContextPropagation.Extract(headers);
        using var activity = NotificationTelemetry.Source.StartActivity(
            $"{message.Channel.ToRoutingKey()} publish", ActivityKind.Producer, parent);
        activity?.SetTag("messaging.operation.type", "publish");
        activity?.SetTag("notification.id", message.NotificationId.ToString());
        TraceContextPropagation.Inject(activity, headers);

        await publisher.PublishAsync(
            new OutboundMessage(
                message.Id.ToString(),
                message.Channel,
                message.NotificationId.ToString(),
                Encoding.UTF8.GetBytes(message.Payload),
                headers),
            cancellationToken);
    }

    private async Task CleanupAsync(CancellationToken cancellationToken)
    {
        await using var scope = scopeFactory.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<NotificationDbContext>();
        var threshold = time.GetUtcNow() - _options.RetentionPeriod;

        var deleted = await db.OutboxMessages
            .Where(o => o.ProcessedAt != null && o.ProcessedAt < threshold)
            .ExecuteDeleteAsync(cancellationToken);

        if (deleted > 0)
        {
            logger.LogInformation("Outbox cleanup removed {Count} processed messages older than {Threshold}", deleted, threshold);
        }
    }

    private TimeSpan Backoff(int attempt)
    {
        var seconds = Math.Min(Math.Pow(2, Math.Min(attempt, 16)), _options.MaxPublishBackoff.TotalSeconds);
        return TimeSpan.FromSeconds(seconds);
    }
}
