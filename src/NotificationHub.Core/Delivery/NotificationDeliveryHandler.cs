using System.Text.Json;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Messaging;
using NotificationHub.Core.Notifications;
using NotificationHub.Core.Templates;

namespace NotificationHub.Core.Delivery;

/// <summary>
/// Worker-side business logic for one message:
/// dedupe/claim → render (pinned template version) → send via provider chain → record outcome.
/// Returns a classified <see cref="HandleResult"/>; the transport decides retry vs dead-letter via <see cref="RetryPolicy"/>.
/// </summary>
public sealed class NotificationDeliveryHandler(
    INotificationStateStore state,
    ITemplateRepository templates,
    ITemplateRenderer renderer,
    IEnumerable<IChannelSender> senders,
    NotificationMetrics metrics,
    TimeProvider time,
    ILogger<NotificationDeliveryHandler> logger) : IInboundMessageHandler
{
    public async Task<HandleResult> HandleAsync(InboundMessage inbound, CancellationToken cancellationToken)
    {
        NotificationMessage? message;
        try
        {
            message = NotificationJson.Deserialize<NotificationMessage>(inbound.Body.Span);
        }
        catch (JsonException ex)
        {
            return HandleResult.Permanent($"Malformed message body: {ex.Message}", "malformed_message");
        }

        if (message is null)
        {
            return HandleResult.Permanent("Empty message body.", "malformed_message");
        }

        var sender = senders.FirstOrDefault(s => s.Channel == message.Channel);
        if (sender is null)
        {
            return HandleResult.Permanent($"No sender is registered for channel '{message.Channel}'.", "channel_not_supported");
        }

        // Claim: skips duplicates (at-least-once delivery) and cancelled notifications,
        // and defers when another replica is delivering the very same notification right now.
        var claim = await state.TryBeginAttemptAsync(message.NotificationId, inbound.Attempt, time.GetUtcNow(), cancellationToken);
        switch (claim)
        {
            case ClaimResult.AlreadyCompleted:
                metrics.Skipped(message.Channel);
                logger.LogInformation(
                    "Notification {NotificationId} skipped (already sent, cancelled or unknown)", message.NotificationId);
                return HandleResult.Skip("Notification is already sent, cancelled or unknown.");

            case ClaimResult.InProgressElsewhere:
                return HandleResult.Transient("Notification is being delivered by another worker.", "in_progress_elsewhere");
        }

        var startedAt = time.GetUtcNow();
        var startTimestamp = time.GetTimestamp();

        try
        {
            var content = await RenderAsync(message, cancellationToken);
            var receipt = await sender.SendAsync(
                new DeliveryRequest(
                    message.NotificationId,
                    message.Channel,
                    message.Recipient,
                    content,
                    message.Sender,
                    message.Metadata,
                    message.CorrelationId),
                cancellationToken);

            var elapsed = time.GetElapsedTime(startTimestamp);
            await MarkSentWithRetriesAsync(message, inbound.Attempt, receipt, elapsed, startedAt);
            metrics.Delivered(message.Channel, receipt.Provider, elapsed, time.GetUtcNow() - message.CreatedAt);

            logger.LogInformation(
                "Notification {NotificationId} delivered via {Provider} (provider id {ProviderMessageId}) in {ElapsedMs} ms",
                message.NotificationId, receipt.Provider, receipt.ProviderMessageId, (long)elapsed.TotalMilliseconds);

            return HandleResult.Success;
        }
        catch (TemplateRenderException ex)
        {
            await RecordFailureAsync(message, inbound.Attempt, null, false, ex.ErrorCode, ex.Message, startTimestamp, startedAt);
            return HandleResult.Permanent(ex.Message, ex.ErrorCode);
        }
        catch (DeliveryException ex)
        {
            var code = ex.ErrorCode ?? (ex.IsTransient ? "provider_transient" : "provider_rejected");
            await RecordFailureAsync(message, inbound.Attempt, ex.Provider, ex.IsTransient, code, ex.Message, startTimestamp, startedAt);
            return ex.IsTransient ? HandleResult.Transient(ex.Message, code) : HandleResult.Permanent(ex.Message, code);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unexpected error while delivering notification {NotificationId}", message.NotificationId);
            await RecordFailureAsync(message, inbound.Attempt, null, true, "unexpected_error", ex.Message, startTimestamp, startedAt);
            return HandleResult.Transient(ex.Message, "unexpected_error");
        }
    }

    public Task OnRetryScheduledAsync(InboundMessage message, HandleResult failure, TimeSpan delay, CancellationToken cancellationToken) =>
        message.NotificationId is { } id
            ? state.MarkRetryingAsync(id, time.GetUtcNow() + delay, cancellationToken)
            : Task.CompletedTask;

    public Task OnDeadLetteredAsync(InboundMessage message, string reason, CancellationToken cancellationToken) =>
        message.NotificationId is { } id
            ? state.MarkDeadLetteredAsync(id, reason, time.GetUtcNow(), cancellationToken)
            : Task.CompletedTask;

    private async Task<RenderedContent> RenderAsync(NotificationMessage message, CancellationToken cancellationToken)
    {
        if (message.Template is { } reference)
        {
            var source = await templates.GetSourceAsync(reference.TemplateId, cancellationToken)
                ?? throw new TemplateRenderException(
                    $"Template '{reference.Key}' v{reference.Version} ({reference.TemplateId}) no longer exists.");

            return await renderer.RenderAsync(source, message.Recipient, message.Data, reference.Locale, cancellationToken);
        }

        if (message.Content is { } inline)
        {
            // Inline content is delivered verbatim: caller-supplied text is never evaluated as a template.
            return new RenderedContent(inline.Subject, inline.Body, inline.HtmlBody);
        }

        throw new TemplateRenderException("Message has neither a template reference nor inline content.");
    }

    /// <summary>
    /// After a successful provider call, losing the status update is preferable to a duplicate message,
    /// so this never throws: it retries briefly and then logs.
    /// </summary>
    private async Task MarkSentWithRetriesAsync(
        NotificationMessage message,
        int attempt,
        DeliveryReceipt receipt,
        TimeSpan elapsed,
        DateTimeOffset startedAt)
    {
        var record = new DeliveryAttemptRecord(attempt, receipt.Provider, true, false, null, null, elapsed, startedAt);
        for (var i = 1; ; i++)
        {
            try
            {
                await state.MarkSentAsync(message.NotificationId, record, receipt.ProviderMessageId, time.GetUtcNow(), CancellationToken.None);
                return;
            }
            catch (Exception ex) when (i < 3)
            {
                logger.LogWarning(ex, "Marking notification {NotificationId} as sent failed (try {Try}/3)", message.NotificationId, i);
                await Task.Delay(TimeSpan.FromMilliseconds(200 * i));
            }
            catch (Exception ex)
            {
                logger.LogError(ex,
                    "Notification {NotificationId} WAS delivered but its status could not be persisted", message.NotificationId);
                return;
            }
        }
    }

    private async Task RecordFailureAsync(
        NotificationMessage message,
        int attempt,
        string? provider,
        bool transient,
        string errorCode,
        string error,
        long startTimestamp,
        DateTimeOffset startedAt)
    {
        metrics.DeliveryFailed(message.Channel, provider, errorCode, transient);
        logger.LogWarning(
            "Delivery attempt {Attempt} for {NotificationId} failed via {Provider} ({ErrorCode}, transient: {Transient}): {Error}",
            attempt, message.NotificationId, provider ?? "n/a", errorCode, transient, error);

        try
        {
            await state.RecordFailedAttemptAsync(
                message.NotificationId,
                new DeliveryAttemptRecord(attempt, provider, false, transient, errorCode, error, time.GetElapsedTime(startTimestamp), startedAt),
                CancellationToken.None);
        }
        catch (Exception ex)
        {
            logger.LogWarning(ex, "Could not record failed attempt for {NotificationId}", message.NotificationId);
        }
    }
}
