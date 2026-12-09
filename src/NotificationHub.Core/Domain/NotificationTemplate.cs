using NotificationHub.Contracts;
using NotificationHub.Core.Templates;

namespace NotificationHub.Core.Domain;

/// <summary>
/// One immutable version of a template, identified by (Key, Channel, Locale, Version).
/// Exactly one version per (Key, Channel, Locale) is active; in-flight messages pin their version,
/// so activating a new version (or rolling back) never affects notifications that are already queued.
/// </summary>
public sealed class NotificationTemplate
{
    private NotificationTemplate() { } // EF Core

    public Guid Id { get; private set; }
    public string Key { get; private set; } = default!;
    public NotificationChannel Channel { get; private set; }
    public string Locale { get; private set; } = default!;
    public int Version { get; private set; }
    public string? Subject { get; private set; }
    public string TextBody { get; private set; } = default!;
    public string? HtmlBody { get; private set; }
    public string? Description { get; private set; }
    public bool IsActive { get; private set; }
    public DateTimeOffset CreatedAt { get; private set; }
    public string? CreatedBy { get; private set; }

    public static NotificationTemplate Create(
        string key,
        NotificationChannel channel,
        string locale,
        int version,
        string? subject,
        string textBody,
        string? htmlBody,
        string? description,
        string? createdBy,
        DateTimeOffset now) => new()
        {
            Id = Guid.CreateVersion7(now),
            Key = TemplateKeys.Normalize(key),
            Channel = channel,
            Locale = LocaleNames.Normalize(locale),
            Version = version,
            Subject = string.IsNullOrWhiteSpace(subject) ? null : subject,
            TextBody = textBody,
            HtmlBody = string.IsNullOrWhiteSpace(htmlBody) ? null : htmlBody,
            Description = description,
            CreatedBy = createdBy,
            CreatedAt = now,
            IsActive = false
        };

    public void Activate() => IsActive = true;

    public void Deactivate() => IsActive = false;

    /// <summary>Template versions are immutable, so the id is a perfect cache key for parsed templates.</summary>
    public TemplateSource ToSource() => new(Id.ToString("N"), Subject, TextBody, HtmlBody);
}
