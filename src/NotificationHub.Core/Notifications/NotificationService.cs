using System.Diagnostics;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Templates;

namespace NotificationHub.Core.Notifications;

public sealed record SendNotificationCommand(
    string ClientId,
    NotificationChannel Channel,
    Recipient Recipient,
    string? TemplateKey,
    string? Locale,
    JsonElement? Data,
    NotificationContent? Content,
    string? Sender,
    DateTimeOffset? ScheduledAt,
    string? IdempotencyKey,
    string? CorrelationId,
    IReadOnlyDictionary<string, string>? Metadata);

/// <param name="Notification">The persisted notification.</param>
/// <param name="IsReplay">True when an earlier request with the same Idempotency-Key was returned.</param>
public sealed record AcceptedNotification(Notification Notification, bool IsReplay);

/// <summary>
/// Accept-side use cases. Accepting a notification never talks to the broker: the notification and its outbox
/// record are committed atomically and the outbox relay publishes asynchronously (transactional outbox pattern).
/// </summary>
public sealed class NotificationService(
    INotificationRepository repository,
    ITemplateRepository templates,
    ITemplateRenderer renderer,
    IOptions<NotificationOptions> options,
    NotificationMetrics metrics,
    TimeProvider time,
    ILogger<NotificationService> logger)
{
    private readonly NotificationOptions _options = options.Value;

    public async Task<AcceptedNotification> AcceptAsync(SendNotificationCommand command, CancellationToken cancellationToken)
    {
        if (!string.IsNullOrWhiteSpace(command.IdempotencyKey))
        {
            var existing = await repository.FindByIdempotencyKeyAsync(command.ClientId, command.IdempotencyKey, cancellationToken);
            if (existing is not null)
            {
                logger.LogInformation(
                    "Idempotent replay for client {ClientId} key {IdempotencyKey} -> {NotificationId}",
                    command.ClientId, command.IdempotencyKey, existing.Id);
                return new AcceptedNotification(existing, IsReplay: true);
            }
        }

        NotificationTemplate? template = null;
        if (!string.IsNullOrWhiteSpace(command.TemplateKey))
        {
            var localeChain = LocaleNames.FallbackChain(command.Locale, _options.DefaultLocale);
            template = await templates.ResolveActiveAsync(
                           TemplateKeys.Normalize(command.TemplateKey), command.Channel, localeChain, cancellationToken)
                       ?? throw new TemplateNotFoundException(command.TemplateKey, command.Channel, command.Locale);

            if (_options.ValidateTemplateDataOnAccept)
            {
                // Fail fast: a missing variable is a caller bug and should surface as HTTP 422, not as a DLQ entry.
                await renderer.RenderAsync(template.ToSource(), command.Recipient, command.Data, template.Locale, cancellationToken);
            }
        }

        var now = time.GetUtcNow();
        var notification = Notification.Create(
            clientId: command.ClientId,
            channel: command.Channel,
            recipient: command.Recipient,
            template: template,
            content: template is null ? command.Content : null,
            dataJson: command.Data is { ValueKind: JsonValueKind.Object } data ? data.GetRawText() : null,
            metadataJson: command.Metadata is { Count: > 0 } metadata ? JsonSerializer.Serialize(metadata) : null,
            sender: command.Sender,
            locale: command.Locale is null ? null : LocaleNames.Normalize(command.Locale),
            scheduledAt: command.ScheduledAt,
            idempotencyKey: command.IdempotencyKey,
            correlationId: command.CorrelationId,
            now: now);

        var outbox = OutboxMessage.Create(
            notification,
            notification.ToMessage(),
            NotificationMessageFactory.CreateHeaders(notification, Activity.Current),
            now);

        try
        {
            await repository.AddAsync(notification, outbox, cancellationToken);
        }
        catch (DuplicateIdempotencyKeyException) when (command.IdempotencyKey is not null)
        {
            // Lost a race against a concurrent request with the same key: return the winner.
            var winner = await repository.FindByIdempotencyKeyAsync(command.ClientId, command.IdempotencyKey, cancellationToken);
            if (winner is not null)
            {
                return new AcceptedNotification(winner, IsReplay: true);
            }

            throw;
        }

        metrics.Accepted(notification.Channel, notification.ClientId, notification.Status == NotificationStatus.Scheduled);
        logger.LogInformation(
            "Notification {NotificationId} accepted ({Channel}, client {ClientId}, template {TemplateKey} v{TemplateVersion}, status {Status})",
            notification.Id, notification.Channel, notification.ClientId, notification.TemplateKey,
            notification.TemplateVersion, notification.Status);

        return new AcceptedNotification(notification, IsReplay: false);
    }

    /// <param name="clientScope">When set, only notifications of this client are visible (non-admin callers).</param>
    public async Task<Notification> GetAsync(Guid id, string? clientScope, CancellationToken cancellationToken)
    {
        var notification = await repository.FindAsync(id, includeAttempts: true, cancellationToken);
        if (notification is null || (clientScope is not null && notification.ClientId != clientScope))
        {
            throw new NotificationNotFoundException(id);
        }

        return notification;
    }

    public Task<PagedResult<Notification>> SearchAsync(NotificationQuery query, CancellationToken cancellationToken) =>
        repository.SearchAsync(query, cancellationToken);

    public async Task CancelAsync(Guid id, string? clientScope, CancellationToken cancellationToken)
    {
        var notification = await GetAsync(id, clientScope, cancellationToken);
        if (!notification.Status.IsCancellable())
        {
            throw new InvalidNotificationStateException(
                $"Notification in status '{notification.Status}' can no longer be cancelled.");
        }

        if (!await repository.TryCancelAsync(id, time.GetUtcNow(), cancellationToken))
        {
            throw new InvalidNotificationStateException(
                "Notification changed state concurrently and can no longer be cancelled.");
        }

        logger.LogInformation("Notification {NotificationId} cancelled", id);
    }

    /// <summary>Re-enqueues a dead-lettered notification through the outbox (e.g. after fixing provider credentials).</summary>
    public async Task<Notification> ResendAsync(Guid id, string? clientScope, CancellationToken cancellationToken)
    {
        var notification = await GetAsync(id, clientScope, cancellationToken);
        var now = time.GetUtcNow();

        notification.PrepareForResend(now);
        var outbox = OutboxMessage.Create(
            notification,
            notification.ToMessage(),
            NotificationMessageFactory.CreateHeaders(notification, Activity.Current),
            now);

        await repository.SaveWithOutboxAsync(notification, outbox, cancellationToken);
        logger.LogInformation("Dead-lettered notification {NotificationId} re-enqueued for delivery", id);
        return notification;
    }
}
