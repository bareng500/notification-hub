using System.Globalization;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Diagnostics;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Infrastructure.Messaging.Kafka;

/// <summary>
/// DLT operations backed by a dedicated "replayer" consumer group: the group's committed offset marks how far the
/// dead-letter topic has been replayed, so stats = unreplayed records and replay is resumable.
/// </summary>
public sealed class KafkaDeadLetterManager(
    KafkaClientFactory clients,
    KafkaTopology topology,
    KafkaMessagePublisher publisher,
    NotificationMetrics metrics,
    TimeProvider time,
    ILogger<KafkaDeadLetterManager> logger) : IDeadLetterManager
{
    private static readonly TimeSpan MetadataTimeout = TimeSpan.FromSeconds(10);

    public async Task<DeadLetterStats> GetStatsAsync(NotificationChannel channel, CancellationToken cancellationToken)
    {
        await topology.EnsureCreatedAsync(cancellationToken);
        var topic = topology.DeadLetterTopic(channel);
        var partitions = GetPartitions(topic);

        using var consumer = new ConsumerBuilder<string, byte[]>(
            clients.CreateConsumerConfig(topology.ReplayGroup(channel), autoCommit: false)).Build();

        var committed = consumer.Committed(partitions, MetadataTimeout)
            .ToDictionary(c => c.TopicPartition, c => c.Offset);

        long pending = 0;
        foreach (var partition in partitions)
        {
            var watermarks = consumer.QueryWatermarkOffsets(partition, MetadataTimeout);
            var start = committed.TryGetValue(partition, out var offset) && offset != Offset.Unset
                ? Math.Max(offset.Value, watermarks.Low.Value)
                : watermarks.Low.Value;
            pending += Math.Max(0, watermarks.High.Value - start);
        }

        return new DeadLetterStats(channel, topic, pending);
    }

    public async Task<DeadLetterReplayResult> ReplayAsync(NotificationChannel channel, int maxMessages, CancellationToken cancellationToken)
    {
        await topology.EnsureCreatedAsync(cancellationToken);
        var topic = topology.DeadLetterTopic(channel);
        var partitions = GetPartitions(topic);

        using var consumer = new ConsumerBuilder<string, byte[]>(
            clients.CreateConsumerConfig(topology.ReplayGroup(channel), autoCommit: false)).Build();

        // Manual assignment from the committed position (or the beginning when nothing was replayed yet).
        consumer.Assign(partitions.Select(p => new TopicPartitionOffset(p, Offset.Stored)));

        var replayedIds = new List<Guid>();
        var replayed = 0;
        try
        {
            while (replayed < maxMessages && !cancellationToken.IsCancellationRequested)
            {
                var result = consumer.Consume(TimeSpan.FromSeconds(replayed == 0 ? 5 : 1));
                if (result is null || result.IsPartitionEOF)
                {
                    break;
                }

                var headers = KafkaHeaders.Read(result.Message.Headers);
                headers[MessageHeaders.Attempt] = "1";
                headers[MessageHeaders.ReplayedAt] = time.GetUtcNow().ToString("O", CultureInfo.InvariantCulture);
                headers.Remove(MessageHeaders.NotBefore);
                headers.Remove(MessageHeaders.DeadLetterReason);
                headers.Remove(MessageHeaders.DeadLetteredAt);

                await publisher.ProduceAsync(
                    topology.MainTopic(channel), result.Message.Key, headers, result.Message.Value, cancellationToken);
                consumer.Commit(result);
                replayed++;

                if (Guid.TryParse(headers.GetValueOrDefault(MessageHeaders.NotificationId), out var notificationId))
                {
                    replayedIds.Add(notificationId);
                }
            }
        }
        finally
        {
            consumer.Close();
        }

        metrics.Replayed(channel, replayed);
        logger.LogInformation("Replayed {Count} record(s) from {Topic}", replayed, topic);
        return new DeadLetterReplayResult(channel, replayed, replayedIds);
    }

    private List<TopicPartition> GetPartitions(string topic)
    {
        var metadata = clients.Admin.GetMetadata(topic, MetadataTimeout);
        return metadata.Topics
            .Where(t => t.Topic == topic)
            .SelectMany(t => t.Partitions.Select(p => new TopicPartition(topic, new Partition(p.PartitionId))))
            .ToList();
    }
}

public sealed class KafkaHealthProbe(KafkaClientFactory clients) : IBrokerHealthProbe
{
    public string Transport => "kafka";

    public Task<(bool Healthy, string? Detail)> CheckAsync(CancellationToken cancellationToken)
    {
        var metadata = clients.Admin.GetMetadata(TimeSpan.FromSeconds(3));
        var healthy = metadata.Brokers.Count > 0;
        return Task.FromResult<(bool, string?)>(healthy
            ? (true, $"{metadata.Brokers.Count} broker(s) reachable")
            : (false, "No Kafka brokers reachable"));
    }
}
