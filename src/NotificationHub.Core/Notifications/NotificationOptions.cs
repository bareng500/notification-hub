namespace NotificationHub.Core.Notifications;

public sealed class NotificationOptions
{
    public const string SectionName = "Notifications";

    /// <summary>Locale used when the request has none, and the last step of the template fallback chain.</summary>
    public string DefaultLocale { get; set; } = "tr-TR";

    /// <summary>
    /// Renders the template once at accept time so missing variables are reported synchronously (HTTP 422)
    /// instead of ending up in the dead-letter queue minutes later.
    /// </summary>
    public bool ValidateTemplateDataOnAccept { get; set; } = true;

    /// <summary>Maximum number of items accepted by the batch endpoint.</summary>
    public int MaxBatchSize { get; set; } = 100;

    /// <summary>How far in the future a notification may be scheduled.</summary>
    public TimeSpan MaxScheduleAhead { get; set; } = TimeSpan.FromDays(30);
}
