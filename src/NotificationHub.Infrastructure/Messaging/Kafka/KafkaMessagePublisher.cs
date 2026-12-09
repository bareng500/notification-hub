using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Infrastructure.Messaging.Kafka;

/// <summary>Idempotent producer (acks=all). The returned task completes once the record is durably replicated.</summary>
public sealed class KafkaMessagePublisher : IMessagePublisher, IDisposable
{
    private readonly IProducer<string, byte[]> _producer;
    private readonly KafkaTopology _topology;

    public KafkaMessagePublisher(KafkaClientFactory clients, KafkaTopology topology, ILogger<KafkaMessagePublisher> logger)
    {
        _topology = topology;
        _producer = new ProducerBuilder<string, byte[]>(clients.CreateProducerConfig())
            .SetErrorHandler((_, error) => logger.LogWarning(
                "Kafka producer error {Code}: {Reason} (fatal: {IsFatal})", error.Code, error.Reason, error.IsFatal))
            .Build();
    }

    public async Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken)
    {
        await _topology.EnsureCreatedAsync(cancellationToken);
        await ProduceAsync(_topology.MainTopic(message.Channel), message.PartitionKey, message.Headers, message.Body, cancellationToken);
    }

    public async Task ProduceAsync(
        string topic,
        string key,
        IReadOnlyDictionary<string, string> headers,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        // Throws ProduceException<string, byte[]> when the record could not be persisted.
        await _producer.ProduceAsync(
            topic,
            new Message<string, byte[]>
            {
                Key = key,
                Value = body.ToArray(),
                Headers = KafkaHeaders.Create(headers)
            },
            cancellationToken);
    }

    public void Dispose()
    {
        _producer.Flush(TimeSpan.FromSeconds(10));
        _producer.Dispose();
    }
}
