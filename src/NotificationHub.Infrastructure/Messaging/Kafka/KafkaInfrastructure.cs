using System.Globalization;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Infrastructure.Messaging.Kafka;

public sealed class KafkaOptions
{
    public const string SectionName = "Messaging:Kafka";

    public string BootstrapServers { get; set; } = "localhost:9092";
    public string TopicPrefix { get; set; } = "notifications";
    public string ConsumerGroupPrefix { get; set; } = "notification-hub";

    /// <summary>Upper bound of parallelism per channel across all worker replicas.</summary>
    public int Partitions { get; set; } = 6;
    public short ReplicationFactor { get; set; } = 1;

    /// <summary>Consumers (one sequential loop each) per worker process.</summary>
    public int ConsumerInstances { get; set; } = 2;

    public bool AutoCreateTopics { get; set; } = true;

    /// <summary>Retention of dead-letter topics.</summary>
    public TimeSpan DeadLetterRetention { get; set; } = TimeSpan.FromDays(30);

    /// <summary>Plaintext | Ssl | SaslPlaintext | SaslSsl — e.g. SaslSsl for Confluent Cloud, Azure Event Hubs, Amazon MSK.</summary>
    public string? SecurityProtocol { get; set; }

    /// <summary>Plain | ScramSha256 | ScramSha512 | OAuthBearer.</summary>
    public string? SaslMechanism { get; set; }

    public string? SaslUsername { get; set; }

    /// <summary>Supply via environment variable (Messaging__Kafka__SaslPassword) or a secret store.</summary>
    public string? SaslPassword { get; set; }
}

/// <summary>
/// Topic layout per channel (non-blocking retry pattern):
/// <code>
/// notifications.email               main topic (key = notification id → per-notification ordering)
/// notifications.email.retry.10s     retry topics, one per configured delay; records carry x-not-before
/// notifications.email.retry.60s     and the consumer pauses the partition until they are due
/// notifications.email.dlt           dead-letter topic (long retention, replayable)
/// </code>
/// </summary>
public sealed class KafkaTopology(
    KafkaClientFactory clients,
    IOptions<KafkaOptions> options,
    IOptions<RetryOptions> retryOptions,
    ILogger<KafkaTopology> logger)
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private volatile bool _ensured;

    private KafkaOptions Options => options.Value;

    public string MainTopic(NotificationChannel channel) => $"{Options.TopicPrefix}.{channel.ToRoutingKey()}";

    public string RetryTopic(NotificationChannel channel, TimeSpan delay) =>
        $"{MainTopic(channel)}.retry.{((long)delay.TotalSeconds).ToString(CultureInfo.InvariantCulture)}s";

    public string DeadLetterTopic(NotificationChannel channel) => $"{MainTopic(channel)}.dlt";

    public IReadOnlyList<string> ConsumerTopics(NotificationChannel channel) =>
        [MainTopic(channel), .. retryOptions.Value.DistinctDelays.Select(d => RetryTopic(channel, d))];

    public string ConsumerGroup(NotificationChannel channel) => $"{Options.ConsumerGroupPrefix}-{channel.ToRoutingKey()}-worker";

    public string ReplayGroup(NotificationChannel channel) => $"{Options.ConsumerGroupPrefix}-{channel.ToRoutingKey()}-dlt-replayer";

    public async Task EnsureCreatedAsync(CancellationToken cancellationToken)
    {
        if (_ensured || !Options.AutoCreateTopics)
        {
            return;
        }

        await _lock.WaitAsync(cancellationToken);
        try
        {
            if (_ensured)
            {
                return;
            }

            var specifications = new List<TopicSpecification>();
            foreach (var channel in Enum.GetValues<NotificationChannel>())
            {
                specifications.AddRange(ConsumerTopics(channel).Select(topic => new TopicSpecification
                {
                    Name = topic,
                    NumPartitions = Options.Partitions,
                    ReplicationFactor = Options.ReplicationFactor
                }));

                specifications.Add(new TopicSpecification
                {
                    Name = DeadLetterTopic(channel),
                    NumPartitions = Options.Partitions,
                    ReplicationFactor = Options.ReplicationFactor,
                    Configs = new Dictionary<string, string>
                    {
                        ["retention.ms"] = ((long)Options.DeadLetterRetention.TotalMilliseconds).ToString(CultureInfo.InvariantCulture)
                    }
                });
            }

            try
            {
                await clients.Admin.CreateTopicsAsync(specifications, new CreateTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(30) });
                logger.LogInformation("Created Kafka topics: {Topics}", string.Join(", ", specifications.Select(s => s.Name)));
            }
            catch (CreateTopicsException ex) when (ex.Results.All(r =>
                                                        r.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
            {
                var created = ex.Results.Where(r => r.Error.Code == ErrorCode.NoError).Select(r => r.Topic).ToList();
                if (created.Count > 0)
                {
                    logger.LogInformation("Created Kafka topics: {Topics}", string.Join(", ", created));
                }
            }

            _ensured = true;
        }
        finally
        {
            _lock.Release();
        }
    }
}

/// <summary>Builds librdkafka configurations from <see cref="KafkaOptions"/> and owns a shared admin client.</summary>
public sealed class KafkaClientFactory : IDisposable
{
    private readonly KafkaOptions _options;
    private readonly string _clientId;
    private readonly Lazy<IAdminClient> _admin;

    public KafkaClientFactory(IOptions<KafkaOptions> options, IHostEnvironment environment)
    {
        _options = options.Value;
        _clientId = $"{environment.ApplicationName}-{Environment.MachineName}";
        _admin = new Lazy<IAdminClient>(() => new AdminClientBuilder(new AdminClientConfig(BaseConfig())).Build());
    }

    public IAdminClient Admin => _admin.Value;

    public ProducerConfig CreateProducerConfig() => new(BaseConfig())
    {
        Acks = Acks.All,
        EnableIdempotence = true,
        LingerMs = 5,
        CompressionType = CompressionType.Lz4,
        MessageTimeoutMs = 30_000
    };

    public ConsumerConfig CreateConsumerConfig(string groupId, bool autoCommit = true) => new(BaseConfig())
    {
        GroupId = groupId,
        EnableAutoCommit = autoCommit,
        // Offsets are stored explicitly after a message is settled (ack/retry/dead-letter): at-least-once.
        EnableAutoOffsetStore = false,
        AutoOffsetReset = AutoOffsetReset.Earliest,
        PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky,
        SessionTimeoutMs = 45_000,
        MaxPollIntervalMs = 300_000
    };

    private ClientConfig BaseConfig()
    {
        var config = new ClientConfig
        {
            BootstrapServers = _options.BootstrapServers,
            ClientId = _clientId
        };

        if (!string.IsNullOrWhiteSpace(_options.SecurityProtocol))
        {
            config.SecurityProtocol = Enum.Parse<SecurityProtocol>(_options.SecurityProtocol, ignoreCase: true);
        }

        if (!string.IsNullOrWhiteSpace(_options.SaslMechanism))
        {
            config.SaslMechanism = Enum.Parse<SaslMechanism>(_options.SaslMechanism, ignoreCase: true);
        }

        if (!string.IsNullOrWhiteSpace(_options.SaslUsername))
        {
            config.SaslUsername = _options.SaslUsername;
        }

        if (!string.IsNullOrWhiteSpace(_options.SaslPassword))
        {
            config.SaslPassword = _options.SaslPassword;
        }

        return config;
    }

    public void Dispose()
    {
        if (_admin.IsValueCreated)
        {
            _admin.Value.Dispose();
        }
    }
}

internal static class KafkaHeaders
{
    public static Headers Create(IReadOnlyDictionary<string, string> headers)
    {
        var result = new Headers();
        foreach (var (key, value) in headers)
        {
            result.Add(key, Encoding.UTF8.GetBytes(value));
        }

        return result;
    }

    public static Dictionary<string, string> Read(Headers? headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is null)
        {
            return result;
        }

        foreach (var header in headers)
        {
            // Last value wins for duplicated keys.
            result[header.Key] = Encoding.UTF8.GetString(header.GetValueBytes());
        }

        return result;
    }
}
