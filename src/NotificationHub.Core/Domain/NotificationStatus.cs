namespace NotificationHub.Core.Domain;

/// <summary>
/// Notification lifecycle:
/// <code>
/// Scheduled/Accepted ──► Queued ──► Processing ──► Sent
///                                       │
///                                       ├──► Retrying ──► Processing ...
///                                       └──► DeadLettered ──► (resend / DLQ replay) ──► Accepted
/// any non-final state ──► Cancelled
/// </code>
/// </summary>
public enum NotificationStatus
{
    Scheduled = 0,
    Accepted = 1,
    Queued = 2,
    Processing = 3,
    Retrying = 4,
    Sent = 5,
    DeadLettered = 6,
    Cancelled = 7
}

public static class NotificationStatusExtensions
{
    /// <summary>Final states are never processed again. DeadLettered is intentionally not final (it can be replayed).</summary>
    public static bool IsFinal(this NotificationStatus status) =>
        status is NotificationStatus.Sent or NotificationStatus.Cancelled;

    public static bool IsCancellable(this NotificationStatus status) =>
        status is NotificationStatus.Scheduled
            or NotificationStatus.Accepted
            or NotificationStatus.Queued
            or NotificationStatus.Retrying;
}
