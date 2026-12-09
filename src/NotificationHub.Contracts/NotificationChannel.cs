namespace NotificationHub.Contracts;

/// <summary>Delivery channel of a notification. Each channel has its own queue/topic and worker.</summary>
public enum NotificationChannel
{
    Email = 1,
    Sms = 2
}

public static class NotificationChannelExtensions
{
    /// <summary>Stable, lower-case routing key used for queues, topics and metrics tags.</summary>
    public static string ToRoutingKey(this NotificationChannel channel) => channel switch
    {
        NotificationChannel.Email => "email",
        NotificationChannel.Sms => "sms",
        _ => throw new ArgumentOutOfRangeException(nameof(channel), channel, "Unknown notification channel.")
    };
}
