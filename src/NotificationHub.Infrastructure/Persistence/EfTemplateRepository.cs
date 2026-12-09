using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Caching.Memory;
using NotificationHub.Contracts;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Templates;

namespace NotificationHub.Infrastructure.Persistence;

internal sealed class EfTemplateRepository(NotificationDbContext db, IMemoryCache cache, TimeProvider time) : ITemplateRepository
{
    private static readonly TimeSpan SourceCacheDuration = TimeSpan.FromHours(1);

    public Task<NotificationTemplate?> GetAsync(Guid id, CancellationToken cancellationToken) =>
        db.Templates.AsNoTracking().FirstOrDefaultAsync(t => t.Id == id, cancellationToken);

    public async Task<TemplateSource?> GetSourceAsync(Guid id, CancellationToken cancellationToken)
    {
        var cacheKey = $"template-source:{id:N}";
        if (cache.TryGetValue(cacheKey, out TemplateSource? cached))
        {
            return cached;
        }

        var template = await GetAsync(id, cancellationToken);
        if (template is null)
        {
            return null;
        }

        var source = template.ToSource();
        cache.Set(cacheKey, source, new MemoryCacheEntryOptions { SlidingExpiration = SourceCacheDuration });
        return source;
    }

    public async Task<NotificationTemplate?> ResolveActiveAsync(
        string key,
        NotificationChannel channel,
        IReadOnlyList<string> localeChain,
        CancellationToken cancellationToken)
    {
        var locales = localeChain.ToList();
        var candidates = await db.Templates
            .AsNoTracking()
            .Where(t => t.Key == key && t.Channel == channel && t.IsActive && locales.Contains(t.Locale))
            .ToListAsync(cancellationToken);

        foreach (var locale in localeChain)
        {
            var match = candidates.FirstOrDefault(t => string.Equals(t.Locale, locale, StringComparison.OrdinalIgnoreCase));
            if (match is not null)
            {
                return match;
            }
        }

        return null;
    }

    public async Task<IReadOnlyList<NotificationTemplate>> ListAsync(
        string? key,
        NotificationChannel? channel,
        string? locale,
        bool activeOnly,
        CancellationToken cancellationToken)
    {
        IQueryable<NotificationTemplate> query = db.Templates.AsNoTracking();
        if (!string.IsNullOrWhiteSpace(key))
        {
            var normalizedKey = TemplateKeys.Normalize(key);
            query = query.Where(t => t.Key == normalizedKey);
        }

        if (channel is { } c)
        {
            query = query.Where(t => t.Channel == c);
        }

        if (!string.IsNullOrWhiteSpace(locale))
        {
            var normalizedLocale = LocaleNames.Normalize(locale);
            query = query.Where(t => t.Locale == normalizedLocale);
        }

        if (activeOnly)
        {
            query = query.Where(t => t.IsActive);
        }

        return await query
            .OrderBy(t => t.Key)
            .ThenBy(t => t.Channel)
            .ThenBy(t => t.Locale)
            .ThenByDescending(t => t.Version)
            .Take(500)
            .ToListAsync(cancellationToken);
    }

    public Task<NotificationTemplate> CreateVersionAsync(NewTemplateVersion version, CancellationToken cancellationToken)
    {
        var key = TemplateKeys.Normalize(version.Key);
        var locale = LocaleNames.Normalize(version.Locale);
        var channel = version.Channel;

        var strategy = db.Database.CreateExecutionStrategy();
        return strategy.ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);

            // Serialize version numbering per template family across all API replicas.
            await AcquireFamilyLockAsync(key, channel, locale, cancellationToken);

            var family = db.Templates.Where(t => t.Key == key && t.Channel == channel && t.Locale == locale);
            var maxVersion = await family.MaxAsync(t => (int?)t.Version, cancellationToken) ?? 0;
            var hasActive = await family.AnyAsync(t => t.IsActive, cancellationToken);

            var template = NotificationTemplate.Create(
                key, channel, locale, maxVersion + 1,
                version.Subject, version.TextBody, version.HtmlBody, version.Description, version.CreatedBy,
                time.GetUtcNow());

            // The first version of a family is always activated.
            if (version.Activate || !hasActive)
            {
                await family.Where(t => t.IsActive)
                    .ExecuteUpdateAsync(s => s.SetProperty(t => t.IsActive, false), cancellationToken);
                template.Activate();
            }

            db.Templates.Add(template);
            await db.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return template;
        });
    }

    public Task<NotificationTemplate?> ActivateAsync(Guid id, CancellationToken cancellationToken)
    {
        var strategy = db.Database.CreateExecutionStrategy();
        return strategy.ExecuteAsync(async () =>
        {
            db.ChangeTracker.Clear();
            await using var transaction = await db.Database.BeginTransactionAsync(cancellationToken);

            var target = await db.Templates.FirstOrDefaultAsync(t => t.Id == id, cancellationToken);
            if (target is null)
            {
                return null;
            }

            await AcquireFamilyLockAsync(target.Key, target.Channel, target.Locale, cancellationToken);

            // Deactivate first: the partial unique index allows only one active version at any time.
            await db.Templates
                .Where(t => t.Key == target.Key && t.Channel == target.Channel && t.Locale == target.Locale &&
                            t.IsActive && t.Id != target.Id)
                .ExecuteUpdateAsync(s => s.SetProperty(t => t.IsActive, false), cancellationToken);

            target.Activate();
            await db.SaveChangesAsync(cancellationToken);
            await transaction.CommitAsync(cancellationToken);
            return (NotificationTemplate?)target;
        });
    }

    private Task AcquireFamilyLockAsync(string key, NotificationChannel channel, string locale, CancellationToken cancellationToken)
    {
        var lockKey = $"template:{key}:{channel}:{locale}";
        return db.Database.ExecuteSqlInterpolatedAsync(
            $"SELECT pg_advisory_xact_lock(hashtext({lockKey}))", cancellationToken);
    }
}
