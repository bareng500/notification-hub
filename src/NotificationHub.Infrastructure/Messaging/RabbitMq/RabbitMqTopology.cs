using System.Globalization;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Messaging;
using RabbitMQ.Client;

namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

/// <summary>
/// Broker topology (declared idempotently by every process on startup):
/// <code>
///                       ┌──────────────────────────── notifications (direct) ───────────────────────────┐
///  API (outbox) ──────► │ rk=email ─► notifications.email   (quorum, DLX=notifications.dlx, delivery-limit) │
///                       │ rk=sms   ─► notifications.sms                                                    │
///                       └───────────────────────────────────────────────────────────────────────────────┘
///  worker: transient failure ──► notifications.retry (direct)
///        rk=email.retry.10s ─► notifications.email.retry.10s  (x-message-ttl=10s, DLX → notifications / rk=email)
///        rk=email.retry.60s ─► notifications.email.retry.60s  (x-message-ttl=60s, ...)
///        ... one queue per configured delay: no head-of-line blocking, no plugin required
///  worker: permanent failure / retries exhausted / nack ──► notifications.dlx (direct)
///        rk=email ─► notifications.email.dlq
/// </code>
/// </summary>
public sealed class RabbitMqTopology(IOptions<RabbitMqOptions> options, IOptions<RetryOptions> retryOptions)
{
    private RabbitMqOptions Options => options.Value;

    public string MainExchange => Options.ExchangeName;
    public string RetryExchange => $"{Options.ExchangeName}.retry";
    public string DeadLetterExchange => $"{Options.ExchangeName}.dlx";

    public static string RoutingKey(NotificationChannel channel) => channel.ToRoutingKey();

    public string MainQueue(NotificationChannel channel) => $"{Options.ExchangeName}.{RoutingKey(channel)}";

    public string RetryQueue(NotificationChannel channel, TimeSpan delay) =>
        $"{Options.ExchangeName}.{RetryRoutingKey(channel, delay)}";

    public static string RetryRoutingKey(NotificationChannel channel, TimeSpan delay) =>
        $"{RoutingKey(channel)}.retry.{((long)delay.TotalSeconds).ToString(CultureInfo.InvariantCulture)}s";

    public string DeadLetterQueue(NotificationChannel channel) => $"{Options.ExchangeName}.{RoutingKey(channel)}.dlq";

    public async Task DeclareAsync(IChannel channel, CancellationToken cancellationToken)
    {
        await channel.ExchangeDeclareAsync(MainExchange, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: cancellationToken);
        await channel.ExchangeDeclareAsync(RetryExchange, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: cancellationToken);
        await channel.ExchangeDeclareAsync(DeadLetterExchange, ExchangeType.Direct, durable: true, autoDelete: false, cancellationToken: cancellationToken);

        foreach (var notificationChannel in Enum.GetValues<NotificationChannel>())
        {
            var routingKey = RoutingKey(notificationChannel);

            // Main work queue: anything rejected (nack requeue=false) or over the delivery limit goes to the DLQ.
            var mainArguments = QueueArguments(deadLetterExchange: DeadLetterExchange, deadLetterRoutingKey: routingKey);
            if (Options.UseQuorumQueues && Options.DeliveryLimit > 0)
            {
                mainArguments["x-delivery-limit"] = Options.DeliveryLimit;
            }

            await DeclareAndBindAsync(channel, MainQueue(notificationChannel), MainExchange, routingKey, mainArguments, cancellationToken);

            // Delayed retry queues: no consumers; when the TTL expires the broker dead-letters back to the main exchange.
            foreach (var delay in retryOptions.Value.DistinctDelays)
            {
                var retryArguments = QueueArguments(deadLetterExchange: MainExchange, deadLetterRoutingKey: routingKey);
                retryArguments["x-message-ttl"] = (long)delay.TotalMilliseconds;

                await DeclareAndBindAsync(
                    channel,
                    RetryQueue(notificationChannel, delay),
                    RetryExchange,
                    RetryRoutingKey(notificationChannel, delay),
                    retryArguments,
                    cancellationToken);
            }

            await DeclareAndBindAsync(
                channel,
                DeadLetterQueue(notificationChannel),
                DeadLetterExchange,
                routingKey,
                QueueArguments(deadLetterExchange: null, deadLetterRoutingKey: null),
                cancellationToken);
        }
    }

    private Dictionary<string, object?> QueueArguments(string? deadLetterExchange, string? deadLetterRoutingKey)
    {
        var arguments = new Dictionary<string, object?>();

        if (Options.UseQuorumQueues)
        {
            arguments["x-queue-type"] = "quorum";
        }

        if (deadLetterExchange is not null)
        {
            arguments["x-dead-letter-exchange"] = deadLetterExchange;
            arguments["x-dead-letter-routing-key"] = deadLetterRoutingKey;

            if (Options.UseQuorumQueues)
            {
                // Broker-side dead-lettering that cannot lose messages (requires reject-publish overflow).
                arguments["x-dead-letter-strategy"] = "at-least-once";
                arguments["x-overflow"] = "reject-publish";
            }
        }

        return arguments;
    }

    private static async Task DeclareAndBindAsync(
        IChannel channel,
        string queue,
        string exchange,
        string routingKey,
        IDictionary<string, object?> arguments,
        CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(
            queue: queue,
            durable: true,
            exclusive: false,
            autoDelete: false,
            arguments: arguments,
            cancellationToken: cancellationToken);

        await channel.QueueBindAsync(queue, exchange, routingKey, cancellationToken: cancellationToken);
    }
}
