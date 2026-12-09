using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;

namespace NotificationHub.Core.Messaging;

/// <summary>
/// Transport-neutral processing pipeline:
/// trace-context restore → scoped handler → outcome → retry policy → settlement (ack / retry / dead-letter).
/// RabbitMQ and Kafka consumers only translate broker deliveries into <see cref="InboundMessage"/> and
/// provide an <see cref="IMessageSettlement"/>; every retry/DLQ decision is made here.
/// </summary>
public sealed class InboundMessageProcessor(
    IServiceScopeFactory scopeFactory,
    RetryPolicy retryPolicy,
    NotificationMetrics metrics,
    ILogger<InboundMessageProcessor> logger)
{
    public async Task ProcessAsync(
        InboundMessage message,
        IMessageSettlement settlement,
        string transport,
        CancellationToken cancellationToken)
    {
        var parentContext = TraceContextPropagation.Extract(message.Headers);
        using var activity = NotificationTelemetry.Source.StartActivity(
            $"{message.Source} process", ActivityKind.Consumer, parentContext);
        activity?.SetTag("messaging.system", transport);
        activity?.SetTag("messaging.operation.type", "process");
        activity?.SetTag("messaging.destination.name", message.Source);
        activity?.SetTag("messaging.message.id", message.MessageId);
        activity?.SetTag("notification.id", message.NotificationId?.ToString());
        activity?.SetTag("notification.channel", message.Channel.ToRoutingKey());
        activity?.SetTag("notification.attempt", message.Attempt);

        using var logScope = logger.BeginScope(new Dictionary<string, object?>
        {
            ["NotificationId"] = message.NotificationId,
            ["CorrelationId"] = message.CorrelationId,
            ["MessageId"] = message.MessageId,
            ["Attempt"] = message.Attempt,
            ["Source"] = message.Source
        });

        await using var serviceScope = scopeFactory.CreateAsyncScope();
        var handler = serviceScope.ServiceProvider.GetRequiredService<IInboundMessageHandler>();

        HandleResult result;
        try
        {
            result = await handler.HandleAsync(message, cancellationToken);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            logger.LogInformation("Shutdown requested while processing; the message is returned to the broker.");
            await settlement.RequeueAsync(CancellationToken.None);
            return;
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Unhandled exception while processing message");
            result = HandleResult.Transient(ex.Message, "unhandled_exception");
        }

        if (!result.IsFailure)
        {
            await settlement.AckAsync(CancellationToken.None);
            activity?.SetStatus(ActivityStatusCode.Ok);
            return;
        }

        activity?.SetStatus(ActivityStatusCode.Error, result.Error);
        activity?.SetTag("error.type", result.ErrorCode);

        var decision = retryPolicy.Decide(result, message.Attempt);
        if (decision.ShouldRetry)
        {
            logger.LogWarning(
                "Attempt {Attempt}/{MaxAttempts} failed ({ErrorCode}): {Error}. Next attempt in {Delay}.",
                message.Attempt, retryPolicy.MaxAttempts, result.ErrorCode, result.Error, decision.Delay);

            await settlement.RetryAsync(decision.Delay, message.Attempt + 1, result, CancellationToken.None);
            metrics.RetryScheduled(message.Channel, message.Attempt, decision.Delay);
            await InvokeSafelyAsync(
                () => handler.OnRetryScheduledAsync(message, result, decision.Delay, CancellationToken.None),
                nameof(IInboundMessageHandler.OnRetryScheduledAsync));
        }
        else
        {
            logger.LogError(
                "Message dead-lettered after attempt {Attempt}: {Reason}", message.Attempt, decision.Reason);

            await settlement.DeadLetterAsync(decision.Reason!, result, CancellationToken.None);
            metrics.DeadLettered(message.Channel, decision.ReasonCode);
            await InvokeSafelyAsync(
                () => handler.OnDeadLetteredAsync(message, decision.Reason!, CancellationToken.None),
                nameof(IInboundMessageHandler.OnDeadLetteredAsync));
        }
    }

    private async Task InvokeSafelyAsync(Func<Task> callback, string name)
    {
        try
        {
            await callback();
        }
        catch (Exception ex)
        {
            // Status bookkeeping must never block message flow; the broker state is the source of truth for delivery.
            logger.LogWarning(ex, "{Callback} failed; continuing", name);
        }
    }
}
