using NotificationHub.Contracts;
using NotificationHub.Core.Domain;

namespace NotificationHub.Core.Templates;

public sealed record NewTemplateVersion(
    string Key,
    NotificationChannel Channel,
    string Locale,
    string? Subject,
    string TextBody,
    string? HtmlBody,
    string? Description,
    string? CreatedBy,
    bool Activate);

public interface ITemplateRepository
{
    /// <summary>Loads an exact template version (uncached, includes the current activation flag).</summary>
    Task<NotificationTemplate?> GetAsync(Guid id, CancellationToken cancellationToken);

    /// <summary>
    /// Loads the renderable content of an exact template version. Content is immutable per version,
    /// so implementations cache it aggressively (hot path of every worker).
    /// </summary>
    Task<TemplateSource?> GetSourceAsync(Guid id, CancellationToken cancellationToken);

    /// <summary>Returns the active version for the first locale in <paramref name="localeChain"/> that has one.</summary>
    Task<NotificationTemplate?> ResolveActiveAsync(
        string key,
        NotificationChannel channel,
        IReadOnlyList<string> localeChain,
        CancellationToken cancellationToken);

    Task<IReadOnlyList<NotificationTemplate>> ListAsync(
        string? key,
        NotificationChannel? channel,
        string? locale,
        bool activeOnly,
        CancellationToken cancellationToken);

    /// <summary>Creates version N+1 atomically (and optionally activates it, deactivating the previous one).</summary>
    Task<NotificationTemplate> CreateVersionAsync(NewTemplateVersion version, CancellationToken cancellationToken);

    /// <summary>Activates a specific version (rollback / roll-forward). Returns null when not found.</summary>
    Task<NotificationTemplate?> ActivateAsync(Guid id, CancellationToken cancellationToken);
}
