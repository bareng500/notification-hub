using System.Diagnostics;
using System.Diagnostics.Metrics;
using NotificationHub.Contracts;

namespace NotificationHub.Core.Diagnostics;

/// <summary>
/// Business metrics exported through OpenTelemetry (meter "NotificationHub").
/// Prometheus names after OTLP → Prometheus conversion: notifications_accepted_total, notifications_delivered_total, ...
/// </summary>
public sealed class NotificationMetrics
{
    public const string MeterName = "NotificationHub";

    private readonly Counter<long> _accepted;
    private readonly Counter<long> _published;
    private readonly Counter<long> _publishFailed;
    private readonly Counter<long> _delivered;
    private readonly Counter<long> _deliveryFailed;
    private readonly Counter<long> _skipped;
    private readonly Counter<long> _retriesScheduled;
    private readonly Counter<long> _deadLettered;
    private readonly Counter<long> _replayed;
    private readonly Histogram<double> _deliveryDuration;
    private readonly Histogram<double> _endToEndLatency;

    public NotificationMetrics(IMeterFactory meterFactory)
    {
        var meter = meterFactory.Create(MeterName);

        _accepted = meter.CreateCounter<long>("notifications.accepted", "{notification}", "Notifications accepted by the API.");
        _published = meter.CreateCounter<long>("notifications.published", "{message}", "Outbox messages published to the broker.");
        _publishFailed = meter.CreateCounter<long>("notifications.publish_failed", "{message}", "Outbox publish attempts that failed.");
        _delivered = meter.CreateCounter<long>("notifications.delivered", "{notification}", "Notifications delivered to a provider.");
        _deliveryFailed = meter.CreateCounter<long>("notifications.delivery_failed", "{attempt}", "Failed delivery attempts.");
        _skipped = meter.CreateCounter<long>("notifications.skipped", "{message}", "Duplicate or cancelled messages skipped by workers.");
        _retriesScheduled = meter.CreateCounter<long>("notifications.retries_scheduled", "{message}", "Messages moved to a delayed retry queue/topic.");
        _deadLettered = meter.CreateCounter<long>("notifications.dead_lettered", "{message}", "Messages moved to the dead-letter queue/topic.");
        _replayed = meter.CreateCounter<long>("notifications.dlq_replayed", "{message}", "Dead-lettered messages replayed.");
        _deliveryDuration = meter.CreateHistogram<double>("notifications.delivery.duration", "ms", "Provider call duration.");
        _endToEndLatency = meter.CreateHistogram<double>("notifications.end_to_end.latency", "ms", "Time from acceptance to successful delivery.");
    }

    public void Accepted(NotificationChannel channel, string clientId, bool scheduled) =>
        _accepted.Add(1, new TagList { { "channel", channel.ToRoutingKey() }, { "client", clientId }, { "scheduled", scheduled } });

    public void Published(NotificationChannel channel) =>
        _published.Add(1, new TagList { { "channel", channel.ToRoutingKey() } });

    public void PublishFailed(NotificationChannel channel) =>
        _publishFailed.Add(1, new TagList { { "channel", channel.ToRoutingKey() } });

    public void Delivered(NotificationChannel channel, string provider, TimeSpan duration, TimeSpan endToEnd)
    {
        var tags = new TagList { { "channel", channel.ToRoutingKey() }, { "provider", provider } };
        _delivered.Add(1, tags);
        _deliveryDuration.Record(duration.TotalMilliseconds, tags);
        _endToEndLatency.Record(Math.Max(0, endToEnd.TotalMilliseconds), tags);
    }

    public void DeliveryFailed(NotificationChannel channel, string? provider, string? errorCode, bool transient) =>
        _deliveryFailed.Add(1, new TagList
        {
            { "channel", channel.ToRoutingKey() },
            { "provider", provider ?? "none" },
            { "error_code", errorCode ?? "unknown" },
            { "transient", transient }
        });

    public void Skipped(NotificationChannel channel) =>
        _skipped.Add(1, new TagList { { "channel", channel.ToRoutingKey() } });

    public void RetryScheduled(NotificationChannel channel, int attempt, TimeSpan delay) =>
        _retriesScheduled.Add(1, new TagList
        {
            { "channel", channel.ToRoutingKey() },
            { "attempt", attempt },
            { "delay_seconds", (long)delay.TotalSeconds }
        });

    public void DeadLettered(NotificationChannel channel, string reasonCode) =>
        _deadLettered.Add(1, new TagList { { "channel", channel.ToRoutingKey() }, { "reason", reasonCode } });

    public void Replayed(NotificationChannel channel, int count) =>
        _replayed.Add(count, new TagList { { "channel", channel.ToRoutingKey() } });
}
