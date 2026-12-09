using System.Text.Json;
using NotificationHub.Contracts;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Notifications;
using NotificationHub.Core.Templates;

namespace NotificationHub.Api.Models;

public sealed record RecipientDto(string Address, string? Name = null);

public sealed record ContentDto(string? Subject, string Body, string? HtmlBody = null);

/// <summary>
/// A notification request. Provide either <see cref="TemplateKey"/> (+ <see cref="Data"/>) or inline <see cref="Content"/>.
/// </summary>
public sealed record SendNotificationRequest(
    NotificationChannel Channel,
    RecipientDto Recipient,
    string? TemplateKey = null,
    string? Locale = null,
    JsonElement? Data = null,
    ContentDto? Content = null,
    string? Sender = null,
    DateTimeOffset? ScheduledAt = null,
    string? CorrelationId = null,
    Dictionary<string, string>? Metadata = null,
    string? IdempotencyKey = null)
{
    public SendNotificationCommand ToCommand(string clientId, string? idempotencyKey, string? correlationId) => new(
        ClientId: clientId,
        Channel: Channel,
        Recipient: new Recipient(Recipient.Address.Trim(), Recipient.Name),
        TemplateKey: TemplateKey,
        Locale: Locale,
        Data: Data,
        Content: Content is null ? null : new NotificationContent(Content.Subject, Content.Body, Content.HtmlBody),
        Sender: Sender,
        ScheduledAt: ScheduledAt,
        IdempotencyKey: idempotencyKey,
        CorrelationId: correlationId,
        Metadata: Metadata);
}

public sealed record BatchSendRequest(List<SendNotificationRequest> Items);

public sealed record NotificationAcceptedResponse(
    Guid Id,
    string Status,
    NotificationChannel Channel,
    string? TemplateKey,
    int? TemplateVersion,
    string? Locale,
    DateTimeOffset CreatedAt,
    DateTimeOffset? ScheduledAt,
    bool IdempotentReplay)
{
    public static NotificationAcceptedResponse From(Notification n, bool replay) => new(
        n.Id, n.Status.ToString(), n.Channel, n.TemplateKey, n.TemplateVersion, n.Locale, n.CreatedAt, n.ScheduledAt, replay);
}

public sealed record BatchItemError(string ErrorCode, string Message);

public sealed record BatchItemResult(int Index, Guid? Id, string? Status, bool IdempotentReplay, BatchItemError? Error);

public sealed record BatchSendResponse(int Accepted, int Failed, IReadOnlyList<BatchItemResult> Items);

public sealed record DeliveryAttemptResponse(
    int AttemptNumber,
    string? Provider,
    bool Succeeded,
    bool IsTransient,
    string? ErrorCode,
    string? Error,
    long DurationMs,
    DateTimeOffset StartedAt);

public sealed record NotificationResponse(
    Guid Id,
    string ClientId,
    NotificationChannel Channel,
    string Status,
    RecipientDto Recipient,
    string? TemplateKey,
    int? TemplateVersion,
    string? Locale,
    string? Sender,
    string? CorrelationId,
    IReadOnlyDictionary<string, string>? Metadata,
    int AttemptCount,
    string? LastError,
    string? Provider,
    string? ProviderMessageId,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    DateTimeOffset? ScheduledAt,
    DateTimeOffset? QueuedAt,
    DateTimeOffset? NextAttemptAt,
    DateTimeOffset? SentAt,
    IReadOnlyList<DeliveryAttemptResponse>? Attempts)
{
    public static NotificationResponse From(Notification n, bool includeAttempts) => new(
        n.Id,
        n.ClientId,
        n.Channel,
        n.Status.ToString(),
        new RecipientDto(n.RecipientAddress, n.RecipientName),
        n.TemplateKey,
        n.TemplateVersion,
        n.Locale,
        n.Sender,
        n.CorrelationId,
        n.Metadata is null ? null : JsonSerializer.Deserialize<Dictionary<string, string>>(n.Metadata),
        n.AttemptCount,
        n.LastError,
        n.Provider,
        n.ProviderMessageId,
        n.CreatedAt,
        n.UpdatedAt,
        n.ScheduledAt,
        n.QueuedAt,
        n.NextAttemptAt,
        n.SentAt,
        includeAttempts
            ? n.Attempts
                .OrderBy(a => a.AttemptNumber)
                .Select(a => new DeliveryAttemptResponse(
                    a.AttemptNumber, a.Provider, a.Succeeded, a.IsTransient, a.ErrorCode, a.Error, a.DurationMs, a.StartedAt))
                .ToList()
            : null);
}

public sealed record PagedResponse<T>(IReadOnlyList<T> Items, int Page, int PageSize, long TotalCount)
{
    public static PagedResponse<T> From<TSource>(PagedResult<TSource> page, Func<TSource, T> map) =>
        new(page.Items.Select(map).ToList(), page.Page, page.PageSize, page.TotalCount);
}

public sealed record CreateTemplateRequest(
    string Key,
    NotificationChannel Channel,
    string Locale,
    string? Subject,
    string TextBody,
    string? HtmlBody = null,
    string? Description = null,
    bool Activate = true);

public sealed record TemplateResponse(
    Guid Id,
    string Key,
    NotificationChannel Channel,
    string Locale,
    int Version,
    bool IsActive,
    string? Subject,
    string TextBody,
    string? HtmlBody,
    string? Description,
    DateTimeOffset CreatedAt,
    string? CreatedBy)
{
    public static TemplateResponse From(NotificationTemplate t) => new(
        t.Id, t.Key, t.Channel, t.Locale, t.Version, t.IsActive, t.Subject, t.TextBody, t.HtmlBody, t.Description, t.CreatedAt, t.CreatedBy);
}

public sealed record TemplatePreviewRequest(
    NotificationChannel Channel,
    Guid? TemplateId = null,
    string? Key = null,
    string? Locale = null,
    RecipientDto? Recipient = null,
    JsonElement? Data = null);

public sealed record TemplatePreviewResponse(string? Subject, string TextBody, string? HtmlBody)
{
    public static TemplatePreviewResponse From(RenderedContent content) => new(content.Subject, content.TextBody, content.HtmlBody);
}
