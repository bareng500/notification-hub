using Microsoft.EntityFrameworkCore;
using Npgsql;
using NotificationHub.Core;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Notifications;

namespace NotificationHub.Infrastructure.Persistence;

internal sealed class EfNotificationRepository(NotificationDbContext db) : INotificationRepository
{
    public Task<Notification?> FindAsync(Guid id, bool includeAttempts, CancellationToken cancellationToken)
    {
        IQueryable<Notification> query = db.Notifications;
        if (includeAttempts)
        {
            query = query.Include(n => n.Attempts.OrderBy(a => a.AttemptNumber).ThenBy(a => a.StartedAt));
        }

        return query.FirstOrDefaultAsync(n => n.Id == id, cancellationToken);
    }

    public Task<Notification?> FindByIdempotencyKeyAsync(string clientId, string idempotencyKey, CancellationToken cancellationToken) =>
        db.Notifications
            .AsNoTracking()
            .FirstOrDefaultAsync(n => n.ClientId == clientId && n.IdempotencyKey == idempotencyKey, cancellationToken);

    public async Task<PagedResult<Notification>> SearchAsync(NotificationQuery query, CancellationToken cancellationToken)
    {
        var page = Math.Max(1, query.Page);
        var pageSize = Math.Clamp(query.PageSize, 1, 200);

        IQueryable<Notification> q = db.Notifications.AsNoTracking();
        if (query.ClientId is not null)
        {
            q = q.Where(n => n.ClientId == query.ClientId);
        }

        if (query.Status is { } status)
        {
            q = q.Where(n => n.Status == status);
        }

        if (query.Channel is { } channel)
        {
            q = q.Where(n => n.Channel == channel);
        }

        if (!string.IsNullOrWhiteSpace(query.Recipient))
        {
            q = q.Where(n => n.RecipientAddress == query.Recipient);
        }

        if (!string.IsNullOrWhiteSpace(query.CorrelationId))
        {
            q = q.Where(n => n.CorrelationId == query.CorrelationId);
        }

        if (query.CreatedFrom is { } from)
        {
            var fromUtc = from.ToUniversalTime();
            q = q.Where(n => n.CreatedAt >= fromUtc);
        }

        if (query.CreatedTo is { } to)
        {
            var toUtc = to.ToUniversalTime();
            q = q.Where(n => n.CreatedAt < toUtc);
        }

        var total = await q.LongCountAsync(cancellationToken);
        var items = await q
            .OrderByDescending(n => n.CreatedAt)
            .ThenByDescending(n => n.Id)
            .Skip((page - 1) * pageSize)
            .Take(pageSize)
            .ToListAsync(cancellationToken);

        return new PagedResult<Notification>(items, page, pageSize, total);
    }

    public async Task AddAsync(Notification notification, OutboxMessage outboxMessage, CancellationToken cancellationToken)
    {
        db.Notifications.Add(notification);
        db.OutboxMessages.Add(outboxMessage);

        try
        {
            // Single SaveChanges = single transaction: notification + outbox are committed atomically.
            await db.SaveChangesAsync(cancellationToken);
        }
        catch (DbUpdateException ex) when (ex.InnerException is PostgresException
                                           {
                                               SqlState: PostgresErrorCodes.UniqueViolation,
                                               ConstraintName: "ux_notifications_client_idempotency_key"
                                           })
        {
            db.ChangeTracker.Clear();
            throw new DuplicateIdempotencyKeyException(notification.ClientId, notification.IdempotencyKey ?? string.Empty, ex);
        }
    }

    public async Task<bool> TryCancelAsync(Guid id, DateTimeOffset now, CancellationToken cancellationToken)
    {
        var affected = await db.Notifications
            .Where(n => n.Id == id &&
                        (n.Status == NotificationStatus.Scheduled ||
                         n.Status == NotificationStatus.Accepted ||
                         n.Status == NotificationStatus.Queued ||
                         n.Status == NotificationStatus.Retrying))
            .ExecuteUpdateAsync(s => s
                .SetProperty(n => n.Status, NotificationStatus.Cancelled)
                .SetProperty(n => n.NextAttemptAt, (DateTimeOffset?)null)
                .SetProperty(n => n.UpdatedAt, now), cancellationToken);

        if (affected == 1)
        {
            // Not strictly required (workers skip cancelled notifications) but avoids a useless publish.
            await db.OutboxMessages
                .Where(o => o.NotificationId == id && o.ProcessedAt == null)
                .ExecuteUpdateAsync(s => s
                    .SetProperty(o => o.ProcessedAt, now)
                    .SetProperty(o => o.LastError, "cancelled"), cancellationToken);
        }

        return affected == 1;
    }

    public async Task SaveWithOutboxAsync(Notification notification, OutboxMessage outboxMessage, CancellationToken cancellationToken)
    {
        db.OutboxMessages.Add(outboxMessage);
        await db.SaveChangesAsync(cancellationToken);
    }
}
