using System.Globalization;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

public sealed class RabbitMqDeadLetterManager(
    RabbitMqConnectionProvider connections,
    RabbitMqTopology topology,
    RabbitMqMessagePublisher publisher,
    NotificationMetrics metrics,
    TimeProvider time,
    ILogger<RabbitMqDeadLetterManager> logger) : IDeadLetterManager
{
    public async Task<DeadLetterStats> GetStatsAsync(NotificationChannel channel, CancellationToken cancellationToken)
    {
        var connection = await connections.GetConnectionAsync(cancellationToken);
        await using var amqpChannel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await topology.DeclareAsync(amqpChannel, cancellationToken);

        var queue = topology.DeadLetterQueue(channel);
        var declareOk = await amqpChannel.QueueDeclarePassiveAsync(queue, cancellationToken);
        return new DeadLetterStats(channel, queue, declareOk.MessageCount);
    }

    public async Task<DeadLetterReplayResult> ReplayAsync(NotificationChannel channel, int maxMessages, CancellationToken cancellationToken)
    {
        var queue = topology.DeadLetterQueue(channel);
        var connection = await connections.GetConnectionAsync(cancellationToken);
        await using var amqpChannel = await connection.CreateChannelAsync(cancellationToken: cancellationToken);
        await topology.DeclareAsync(amqpChannel, cancellationToken);

        var replayedIds = new List<Guid>();
        var replayed = 0;

        for (var i = 0; i < maxMessages; i++)
        {
            var result = await amqpChannel.BasicGetAsync(queue, autoAck: false, cancellationToken);
            if (result is null)
            {
                break;
            }

            var headers = RabbitMqHeaders.Read(result.BasicProperties);
            headers[MessageHeaders.Attempt] = "1";
            headers[MessageHeaders.ReplayedAt] = time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);
            headers.Remove(MessageHeaders.DeadLetterReason);
            headers.Remove(MessageHeaders.DeadLetteredAt);

            try
            {
                await publisher.PublishAsync(
                    topology.MainExchange,
                    RabbitMqTopology.RoutingKey(channel),
                    result.BasicProperties.MessageId ?? Guid.NewGuid().ToString(),
                    headers,
                    result.Body.ToArray(),
                    cancellationToken);

                await amqpChannel.BasicAckAsync(result.DeliveryTag, multiple: false, cancellationToken);
                replayed++;

                if (Guid.TryParse(headers.GetValueOrDefault(MessageHeaders.NotificationId), out var notificationId))
                {
                    replayedIds.Add(notificationId);
                }
            }
            catch
            {
                await amqpChannel.BasicNackAsync(result.DeliveryTag, multiple: false, requeue: true, CancellationToken.None);
                throw;
            }
        }

        metrics.Replayed(channel, replayed);
        logger.LogInformation("Replayed {Count} message(s) from {Queue}", replayed, queue);
        return new DeadLetterReplayResult(channel, replayed, replayedIds);
    }
}

public sealed class RabbitMqHealthProbe(RabbitMqConnectionProvider connections) : IBrokerHealthProbe
{
    public string Transport => "rabbitmq";

    public async Task<(bool Healthy, string? Detail)> CheckAsync(CancellationToken cancellationToken)
    {
        var connection = await connections.GetConnectionAsync(cancellationToken);
        return connection.IsOpen
            ? (true, $"Connected to {connection.Endpoint}")
            : (false, $"Connection to {connection.Endpoint} is closed or recovering");
    }
}
