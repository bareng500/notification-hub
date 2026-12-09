using System.Diagnostics;

namespace NotificationHub.Core.Diagnostics;

public static class NotificationTelemetry
{
    public const string ActivitySourceName = "NotificationHub";

    public static readonly ActivitySource Source = new(
        ActivitySourceName,
        typeof(NotificationTelemetry).Assembly.GetName().Version?.ToString() ?? "1.0.0");
}

/// <summary>W3C trace-context propagation over message headers using the BCL propagator (no OpenTelemetry dependency).</summary>
public static class TraceContextPropagation
{
    public static void Inject(Activity? activity, IDictionary<string, string> headers)
    {
        if (activity is null)
        {
            return;
        }

        DistributedContextPropagator.Current.Inject(activity, headers, static (carrier, name, value) =>
        {
            if (carrier is IDictionary<string, string> target)
            {
                target[name] = value;
            }
        });
    }

    public static ActivityContext Extract(IReadOnlyDictionary<string, string> headers)
    {
        DistributedContextPropagator.Current.ExtractTraceIdAndState(
            headers,
            static (object? carrier, string name, out string? value, out IEnumerable<string>? values) =>
            {
                values = null;
                value = carrier is IReadOnlyDictionary<string, string> source && source.TryGetValue(name, out var found)
                    ? found
                    : null;
            },
            out var traceParent,
            out var traceState);

        return ActivityContext.TryParse(traceParent, traceState, out var context) ? context : default;
    }
}
