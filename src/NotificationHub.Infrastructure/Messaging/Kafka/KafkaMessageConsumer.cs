using System.Globalization;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Infrastructure.Messaging.Kafka;

/// <summary>
/// Consumer-group member subscribed to the main topic and all retry topics of a channel.
/// Retry records that are not yet due pause their partition (keeping the poll loop and group membership alive)
/// and are resumed exactly when due — no sleeping consumers, no rebalance storms.
/// Offsets are stored only after a record is settled, so processing is at-least-once and never skips a record.
/// </summary>
public sealed class KafkaMessageConsumer(
    KafkaClientFactory clients,
    KafkaTopology topology,
    KafkaMessagePublisher publisher,
    InboundMessageProcessor processor,
    IOptions<KafkaOptions> options,
    TimeProvider time,
    ILogger<KafkaMessageConsumer> logger) : IMessageConsumer
{
    private const string Transport = "kafka";

    public async Task RunAsync(NotificationChannel channel, CancellationToken stoppingToken)
    {
        await topology.EnsureCreatedAsync(stoppingToken);

        var instances = Math.Max(1, options.Value.ConsumerInstances);
        var loops = Enumerable.Range(1, instances)
            .Select(instance => Task.Factory.StartNew(
                    () => ConsumeLoopAsync(channel, instance, stoppingToken),
                    stoppingToken,
                    TaskCreationOptions.LongRunning,
                    TaskScheduler.Default)
                .Unwrap());

        await Task.WhenAll(loops);
    }

    private async Task ConsumeLoopAsync(NotificationChannel channel, int instance, CancellationToken stoppingToken)
    {
        var topics = topology.ConsumerTopics(channel);
        var groupId = topology.ConsumerGroup(channel);
        var paused = new Dictionary<TopicPartition, DateTimeOffset>();

        using var consumer = new ConsumerBuilder<string, byte[]>(clients.CreateConsumerConfig(groupId))
            .SetErrorHandler((_, error) => logger.LogWarning(
                "Kafka consumer #{Instance} error {Code}: {Reason} (fatal: {IsFatal})", instance, error.Code, error.Reason, error.IsFatal))
            .SetPartitionsAssignedHandler((_, partitions) => logger.LogInformation(
                "Consumer #{Instance} assigned: {Partitions}", instance, string.Join(", ", partitions)))
            .SetPartitionsRevokedHandler((_, partitions) =>
            {
                foreach (var partition in partitions)
                {
                    paused.Remove(partition.TopicPartition);
                }
            })
            .Build();

        consumer.Subscribe(topics);
        logger.LogInformation("Kafka consumer #{Instance} ({Group}) subscribed to {Topics}", instance, groupId, string.Join(", ", topics));

        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                ResumeDuePartitions(consumer, paused);

                ConsumeResult<string, byte[]>? result;
                try
                {
                    result = consumer.Consume(TimeSpan.FromMilliseconds(500));
                }
                catch (ConsumeException ex)
                {
                    logger.LogError(ex, "Kafka consume error: {Reason}", ex.Error.Reason);
                    continue;
                }

                if (result is null || result.IsPartitionEOF)
                {
                    continue;
                }

                var headers = KafkaHeaders.Read(result.Message.Headers);
                if (TryGetDueTime(headers, out var due) && due > time.GetUtcNow())
                {
                    // Not due yet: rewind and pause this partition until it is.
                    consumer.Pause([result.TopicPartition]);
                    consumer.Seek(result.TopicPartitionOffset);
                    paused[result.TopicPartition] = due;
                    continue;
                }

                var message = new InboundMessage
                {
                    MessageId = headers.GetValueOrDefault(MessageHeaders.MessageId)
                                ?? $"{result.Topic}/{result.Partition.Value}/{result.Offset.Value}",
                    Channel = channel,
                    Body = result.Message.Value,
                    Headers = headers,
                    Attempt = InboundMessage.ParseAttempt(headers),
                    Source = result.Topic
                };

                try
                {
                    await processor.ProcessAsync(
                        message,
                        new KafkaSettlement(consumer, result, message, publisher, topology, time),
                        Transport,
                        stoppingToken);
                }
                catch (Exception ex) when (!stoppingToken.IsCancellationRequested)
                {
                    // Never store an offset past an unsettled record: rewind and try again shortly.
                    logger.LogError(ex, "Settlement failed at {Topic}[{Partition}]@{Offset}; rewinding",
                        result.Topic, result.Partition.Value, result.Offset.Value);
                    consumer.Seek(result.TopicPartitionOffset);
                    await Task.Delay(TimeSpan.FromSeconds(5), stoppingToken);
                }
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // shutting down
        }
        finally
        {
            try
            {
                consumer.Close(); // commits stored offsets and leaves the group cleanly
            }
            catch (Exception ex)
            {
                logger.LogWarning(ex, "Closing Kafka consumer #{Instance} failed", instance);
            }
        }
    }

    private void ResumeDuePartitions(IConsumer<string, byte[]> consumer, Dictionary<TopicPartition, DateTimeOffset> paused)
    {
        if (paused.Count == 0)
        {
            return;
        }

        var now = time.GetUtcNow();
        var due = paused.Where(p => p.Value <= now).Select(p => p.Key).ToList();
        if (due.Count == 0)
        {
            return;
        }

        consumer.Resume(due);
        foreach (var partition in due)
        {
            paused.Remove(partition);
        }
    }

    private static bool TryGetDueTime(IReadOnlyDictionary<string, string> headers, out DateTimeOffset due)
    {
        if (headers.TryGetValue(MessageHeaders.NotBefore, out var raw) &&
            long.TryParse(raw, NumberStyles.Integer, CultureInfo.InvariantCulture, out var unixMs))
        {
            due = DateTimeOffset.FromUnixTimeMilliseconds(unixMs);
            return true;
        }

        due = default;
        return false;
    }
}

internal sealed class KafkaSettlement(
    IConsumer<string, byte[]> consumer,
    ConsumeResult<string, byte[]> result,
    InboundMessage message,
    KafkaMessagePublisher publisher,
    KafkaTopology topology,
    TimeProvider time) : IMessageSettlement
{
    public Task AckAsync(CancellationToken cancellationToken)
    {
        consumer.StoreOffset(result);
        return Task.CompletedTask;
    }

    /// <summary>Do not store the offset: the record is consumed again after restart/rebalance.</summary>
    public Task RequeueAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task RetryAsync(TimeSpan delay, int nextAttempt, HandleResult failure, CancellationToken cancellationToken)
    {
        var now = time.GetUtcNow();
        var headers = new Dictionary<string, string>(message.Headers, StringComparer.OrdinalIgnoreCase)
        {
            [MessageHeaders.Attempt] = nextAttempt.ToString(CultureInfo.InvariantCulture),
            [MessageHeaders.NotBefore] = (now + delay).ToUnixTimeMilliseconds().ToString(CultureInfo.InvariantCulture),
            [MessageHeaders.LastError] = failure.Error.Truncate(1000) ?? string.Empty,
            [MessageHeaders.LastErrorCode] = failure.ErrorCode ?? string.Empty
        };
        headers.TryAdd(MessageHeaders.FirstAttemptAt, now.ToString("O", CultureInfo.InvariantCulture));

        await publisher.ProduceAsync(topology.RetryTopic(message.Channel, delay), result.Message.Key, headers, message.Body, cancellationToken);
        consumer.StoreOffset(result);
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
        headers.Remove(MessageHeaders.NotBefore);

        await publisher.ProduceAsync(topology.DeadLetterTopic(message.Channel), result.Message.Key, headers, message.Body, cancellationToken);
        consumer.StoreOffset(result);
    }
}
