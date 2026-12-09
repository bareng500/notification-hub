namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

public sealed class RabbitMqOptions
{
    public const string SectionName = "Messaging:RabbitMq";

    /// <summary>
    /// Optional AMQP URI (amqp[s]://&lt;user&gt;:&lt;password&gt;@&lt;host&gt;:&lt;port&gt;/&lt;vhost&gt;). Takes precedence over the
    /// discrete settings. Works with CloudAMQP, Amazon MQ for RabbitMQ, self-hosted clusters, etc.
    /// Supply it via environment variables / a secret store — never commit it.
    /// </summary>
    public string? ConnectionString { get; set; }

    public string HostName { get; set; } = "localhost";
    public int Port { get; set; } = 5672;
    public string VirtualHost { get; set; } = "/";

    /// <summary>Leave empty to use the client library default (local development only).</summary>
    public string? UserName { get; set; }

    /// <summary>Supply via environment variable (Messaging__RabbitMq__Password) or a secret store.</summary>
    public string? Password { get; set; }

    public bool UseTls { get; set; }

    /// <summary>Prefix for every exchange and queue.</summary>
    public string ExchangeName { get; set; } = "notifications";

    /// <summary>Unacknowledged messages buffered per consumer.</summary>
    public ushort PrefetchCount { get; set; } = 32;

    /// <summary>Messages processed in parallel per worker process.</summary>
    public ushort ConsumerConcurrency { get; set; } = 8;

    /// <summary>Quorum queues are replicated and support delivery limits + at-least-once dead-lettering.</summary>
    public bool UseQuorumQueues { get; set; } = true;

    /// <summary>
    /// Poison-message guard (quorum queues): a message redelivered more than this many times (e.g. it crashes the
    /// worker every time) is dead-lettered by the broker itself.
    /// </summary>
    public int DeliveryLimit { get; set; } = 10;

    /// <summary>Grace period for in-flight messages on shutdown before they are cancelled and requeued.</summary>
    public TimeSpan ShutdownTimeout { get; set; } = TimeSpan.FromSeconds(25);
}
