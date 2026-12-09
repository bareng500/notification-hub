using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Options;
using NotificationHub.Core;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Notifications;

namespace NotificationHub.Infrastructure.Persistence;

public sealed class DatabaseOptions
{
    public const string SectionName = "Database";

    /// <summary>Creates the schema on startup (development / docker-compose). Use EF migrations in production.</summary>
    public bool EnsureCreated { get; set; }

    /// <summary>Seeds a few sample templates (welcome, password-reset, otp, order-shipped) when none exist.</summary>
    public bool SeedSampleTemplates { get; set; }

    /// <summary>How long a worker owns a notification while delivering it (must exceed the provider chain timeout).</summary>
    public TimeSpan ProcessingLease { get; set; } = TimeSpan.FromMinutes(2);
}

/// <summary>
/// Worker-side state transitions implemented as single conditional UPDATE statements, so concurrent
/// replicas and redeliveries can never move a notification backwards (e.g. Sent → Processing).
/// </summary>
internal sealed class EfNotificationStateStore(NotificationDbContext db, IOptions<DatabaseOptions> options, TimeProvider time)
    : INotificationStateStore
{
    public async Task<ClaimResult> TryBeginAttemptAsync(Guid notificationId, int attempt, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var leaseExpiredBefore = now - options.Value.ProcessingLease;

        var affected = await db.Notifications
            .Where(n => n.Id == notificationId &&
                        n.Status != NotificationStatus.Sent &&
                        n.Status != NotificationStatus.Cancelled &&
                        (n.Status != NotificationStatus.Processing || n.UpdatedAt < leaseExpiredBefore))
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.Processing)
                .SetProperty(n => n.AttemptCount, attempt)
                .SetProperty(n => n.NextAttemptAt, (DateTimeOffset?)null)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);

        if (affected == 1)
        {
            return ClaimResult.Claimed;
        }

        var status = await db.Notifications
            .Where(n => n.Id == notificationId)
            .Select(n => (NotificationStatus?)n.Status)
            .FirstOrDefaultAsync(cancellationToken);

        return status == NotificationStatus.Processing ? ClaimResult.InProgressElsewhere : ClaimResult.AlreadyCompleted;
    }

    public async Task MarkSentAsync(
        Guid notificationId,
        DeliveryAttemptRecord attempt,
        string? providerMessageId,
        DateTimeOffset sentAt,
        CancellationToken cancellationToken)
    {
        await db.Notifications
            .Where(n => n.Id == notificationId)
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.Sent)
                .SetProperty(n => n.SentAt, sentAt)
                .SetProperty(n => n.Provider, attempt.Provider)
                .SetProperty(n => n.ProviderMessageId, providerMessageId)
                .SetProperty(n => n.LastError, (string?)null)
                .SetProperty(n => n.NextAttemptAt, (DateTimeOffset?)null)
                .SetProperty(n => n.UpdatedAt, sentAt), cancellationToken);

        await AddAttemptAsync(notificationId, attempt, cancellationToken);
    }

    public async Task RecordFailedAttemptAsync(Guid notificationId, DeliveryAttemptRecord attempt, CancellationToken cancellationToken)
    {
        var error = attempt.Error.Truncate(2000);
        var now = time.GetUtcNow();

        await db.Notifications
            .Where(n => n.Id == notificationId)
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.LastError, error)
                .SetProperty(n => n.Provider, attempt.Provider)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);

        await AddAttemptAsync(notificationId, attempt, cancellationToken);
    }

    public Task MarkRetryingAsync(Guid notificationId, DateTimeOffset nextAttemptAt, CancellationToken cancellationToken)
    {
        var now = time.GetUtcNow();
        return db.Notifications
            .Where(n => n.Id == notificationId && n.Status == NotificationStatus.Processing)
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.Retrying)
                .SetProperty(n => n.NextAttemptAt, nextAttemptAt)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);
    }

    public Task MarkDeadLetteredAsync(Guid notificationId, string reason, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var error = reason.Truncate(2000);
        return db.Notifications
            .Where(n => n.Id == notificationId &&
                        n.Status != NotificationStatus.Sent &&
                        n.Status != NotificationStatus.Cancelled)
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.DeadLettered)
                .SetProperty(n => n.LastError, error)
                .SetProperty(n => n.NextAttemptAt, (DateTimeOffset?)null)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);
    }

    public Task MarkQueuedAsync(IReadOnlyCollection<Guid> notificationIds, DateTimeOffset now, CancellationToken cancellationToken)
    {
        if (notificationIds.Count == 0)
        {
            return Task.CompletedTask;
        }

        var ids = notificationIds.ToList();
        return db.Notifications
            .Where(n => ids.Contains(n.Id) &&
                        (n.Status == NotificationStatus.Accepted || n.Status == NotificationStatus.Scheduled))
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.Queued)
                .SetProperty(n => n.QueuedAt, now)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);
    }

    private async Task AddAttemptAsync(Guid notificationId, DeliveryAttemptRecord attempt, CancellationToken cancellationToken)
    {
        db.DeliveryAttempts.Add(DeliveryAttempt.Create(
            notificationId,
            attempt.AttemptNumber,
            attempt.Provider,
            attempt.Succeeded,
            attempt.IsTransient,
            attempt.ErrorCode,
            attempt.Error,
            attempt.Duration,
            attempt.StartedAt));
        await db.SaveChangesAsync(cancellationToken);
    }
}
