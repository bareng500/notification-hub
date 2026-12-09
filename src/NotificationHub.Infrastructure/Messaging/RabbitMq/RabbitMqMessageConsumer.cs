using System.Globalization;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Core.Messaging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

/// <summary>
/// Competing consumer for one channel's main queue with bounded concurrency (prefetch + dispatch concurrency),
/// manual acknowledgements and graceful draining on shutdown.
/// </summary>
public sealed class RabbitMqMessageConsumer(
    RabbitMqConnectionProvider connections,
    RabbitMqTopology topology,
    RabbitMqMessagePublisher publisher,
    InboundMessageProcessor processor,
    IOptions<RabbitMqOptions> options,
    TimeProvider time,
    ILogger<RabbitMqMessageConsumer> logger) : IMessageConsumer
{
    private const string Transport = "rabbitmq";

    public async Task RunAsync(NotificationChannel channel, CancellationToken stoppingToken)
    {
        var queue = topology.MainQueue(channel);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await ConsumeAsync(channel, queue, stoppingToken);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                logger.LogError(ex, "Consumer for {Queue} failed; restarting in 5 seconds", queue);
                try
                {
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                }
                catch (OperationCanceledException)
                {
                    break;
                }
            }
        }
    }

    private async Task ConsumeAsync(NotificationChannel notificationChannel, string queue, CancellationToken stoppingToken)
    {
        var settings = options.Value;
        var connection = await connections.GetConnectionAsync(stoppingToken);

        await using var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: Math.Max((ushort)1, settings.ConsumerConcurrency)),
            stoppingToken);

        await topology.DeclareAsync(channel, stoppingToken);
        await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: settings.PrefetchCount, global: false, cancellationToken: stoppingToken);

        // In-flight handlers get their own token, cancelled only when the shutdown grace period is over.
        using var processingCts = new CancellationTokenSource();
        var inFlight = 0;
        var stopping = false;
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += async (_, delivery) =>
        {
            Interlocked.Increment(ref inFlight);
            try
            {
                await HandleDeliveryAsync(channel, notificationChannel, queue, delivery, processingCts.Token);
            }
            finally
            {
                if (Interlocked.Decrement(ref inFlight) == 0 && Volatile.Read(ref stopping))
                {
                    drained.TrySetResult();
                }
            }
        };

        var consumerTag = await channel.BasicConsumeAsync(queue, autoAck: false, consumer: consumer, cancellationToken: stoppingToken);
        logger.LogInformation(
            "Consuming {Queue} (prefetch {Prefetch}, concurrency {Concurrency})",
            queue, settings.PrefetchCount, settings.ConsumerConcurrency);

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);

                // Connection-level failures are healed by automatic recovery; a channel closed by the broker
                // (channel-level error) is not, so rebuild the consumer in that case.
                if (channel.IsClosed && connection.IsOpen)
                {
                    logger.LogWarning("Channel for {Queue} was closed ({Reason}); re-creating consumer", queue, channel.CloseReason);
                    return;
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // graceful shutdown below
        }

        Volatile.Write(ref stopping, true);
        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, CancellationToken.None);
            }
        }
        catch (Exception ex)
        {
            logger.LogDebug(ex, "Cancelling consumer {ConsumerTag} failed", consumerTag);
        }

        if (Volatile.Read(ref inFlight) > 0)
        {
            logger.LogInformation("Waiting up to {Timeout} for {Count} in-flight message(s) on {Queue}",
                settings.ShutdownTimeout, Volatile.Read(ref inFlight), queue);

            var finished = await Task.WhenAny(drained.Task, Task.Delay(settings.ShutdownTimeout, CancellationToken.None));
            if (finished != drained.Task)
            {
                await processingCts.CancelAsync();
                await Task.WhenAny(drained.Task, Task.Delay(TimeSpan.FromSeconds(5), CancellationToken.None));
            }
        }

        logger.LogInformation("Consumer for {Queue} stopped", queue);
    }

    private async Task HandleDeliveryAsync(
        IChannel channel,
        NotificationChannel notificationChannel,
        string queue,
        BasicDeliverEventArgs delivery,
        CancellationToken cancellationToken)
    {
        var headers = RabbitMqHeaders.Read(delivery.BasicProperties);
        var message = new InboundMessage
        {
            MessageId = delivery.BasicProperties.MessageId ?? delivery.DeliveryTag.ToString(CultureInfo.InvariantCulture),
            Channel = notificationChannel,
            Body = delivery.Body.ToArray(), // the broker buffer is only valid during the callback
            Headers = headers,
            Attempt = InboundMessage.ParseAttempt(headers),
            Redelivered = delivery.Redelivered,
            Source = queue
        };

        var settlement = new RabbitMqSettlement(channel, delivery.DeliveryTag, message, publisher, topology, time, logger);
        try
        {
            await processor.ProcessAsync(message, settlement, Transport, cancellationToken);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Processing pipeline failed for {MessageId}; message will be redelivered", message.MessageId);
            await settlement.TryNackAsync(requeue: true);
        }
    }
}

/// <summary>Settles a single delivery exactly once.</summary>
internal sealed class RabbitMqSettlement(
    IChannel channel,
    ulong deliveryTag,
    InboundMessage message,
    RabbitMqMessagePublisher publisher,
    RabbitMqTopology topology,
    TimeProvider time,
    ILogger logger) : IMessageSettlement
{
    private int _settled;

    public Task AckAsync(CancellationToken cancellationToken) =>
        SettleOnceAsync(() => channel.BasicAckAsync(deliveryTag, multiple: false, cancellationToken).AsTask());

    public Task RequeueAsync(CancellationToken cancellationToken) =>
        SettleOnceAsync(() => channel.BasicNackAsync(deliveryTag, multiple: false, requeue: true, cancellationToken).AsTask());

    public async Task RetryAsync(TimeSpan delay, int nextAttempt, HandleResult failure, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.Attempt] = nextAttempt.ToString(CultureInfo.InvariantCulture),
            [MessageHeaders.LastError] = failure.Error.Truncate(1000) ?? string.Empty,
            [MessageHeaders.LastErrorCode] = failure.ErrorCode ?? string.Empty
        };
        headers.TryAdd(MessageHeaders.FirstAttemptAt, time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture));

        try
        {
            // Publish (confirmed) BEFORE acking: a crash in between yields a duplicate, never a loss.
            await publisher.PublishAsync(
                topology.RetryExchange,
                RabbitMqTopology.RetryRoutingKey(message.Channel, delay),
                message.MessageId,
                headers,
                message.Body,
                cancellationToken);
            await AckAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            logger.LogError(ex, "Moving {MessageId} to the retry queue failed; requeueing for immediate redelivery", message.MessageId);
            await TryNackAsync(requeue: true);
        }
    }

    public async Task DeadLetterAsync(string reason, HandleResult failure, CancellationToken cancellationToken)
    {
        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.DeadLetterReason] = reason.Truncate(1000) ?? string.Empty,
            [MessageHeaders.DeadLetteredAt] = time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture),
            [MessageHeaders.LastError] = failure.Error.Truncate(1000) ?? string.Empty,
            [MessageHeaders.LastErrorCode] = failure.ErrorCode ?? string.Empty
        };

        try
        {
            await publisher.PublishAsync(
                topology.DeadLetterExchange,
                RabbitMqTopology.RoutingKey(message.Channel),
                message.MessageId,
                headers,
                message.Body,
                cancellationToken);
            await AckAsync(cancellationToken);
        }
        catch (Exception ex)
        {
            // Fallback: the main queue's x-dead-letter-exchange routes rejected messages to the same DLQ.
            logger.LogError(ex, "Explicit dead-lettering of {MessageId} failed; rejecting to broker DLX", message.MessageId);
            await TryNackAsync(requeue: false);
        }
    }

    public async Task TryNackAsync(bool requeue)
    {
        try
        {
            await SettleOnceAsync(() =>
                channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, CancellationToken.None).AsTask());
        }
        catch (Exception ex)
        {
            // Channel is gone: the broker will redeliver the unacked message on another channel.
            logger.LogWarning(ex, "Nack of delivery {DeliveryTag} failed", deliveryTag);
        }
    }

    private Task SettleOnceAsync(Func<Task> settle) =>
        Interlocked.Exchange(ref _settled, 1) == 0 ? settle() : Task.CompletedTask;
}
