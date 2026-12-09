using Microsoft.Extensions.Options;

namespace NotificationHub.Core.Messaging;

public sealed class RetryOptions
{
    public const string SectionName = "Messaging:Retry";

    public static readonly IReadOnlyList<TimeSpan> DefaultDelays =
    [
        TimeSpan.FromSeconds(10),
        TimeSpan.FromMinutes(1),
        TimeSpan.FromMinutes(5),
        TimeSpan.FromMinutes(30),
        TimeSpan.FromHours(2)
    ];

    /// <summary>
    /// Delay before each retry hop. A transient failure on attempt N is retried after <c>Delays[N-1]</c>;
    /// when the list is exhausted the message is dead-lettered. Each distinct delay becomes its own
    /// retry queue (RabbitMQ, TTL + DLX) or retry topic (Kafka), so there is no head-of-line blocking.
    /// Left empty here on purpose: the configuration binder appends to pre-populated lists.
    /// </summary>
    public List<TimeSpan> Delays { get; set; } = [];

    public IReadOnlyList<TimeSpan> EffectiveDelays => Delays.Count > 0 ? Delays : DefaultDelays;

    public int MaxAttempts => EffectiveDelays.Count + 1;

    /// <summary>Distinct delays in ascending order (one retry queue/topic each).</summary>
    public IReadOnlyList<TimeSpan> DistinctDelays => EffectiveDelays.Distinct().Order().ToArray();
}

public readonly record struct RetryDecision(bool ShouldRetry, TimeSpan Delay, string? Reason, string ReasonCode)
{
    public static RetryDecision RetryAfter(TimeSpan delay) => new(true, delay, null, "retry");

    public static RetryDecision DeadLetter(string reason, string reasonCode) => new(false, TimeSpan.Zero, reason, reasonCode);
}

/// <summary>Single source of truth for "retry or dead-letter?" — shared by every transport.</summary>
public sealed class RetryPolicy(IOptions<RetryOptions> options)
{
    public IReadOnlyList<TimeSpan> Delays => options.Value.EffectiveDelays;

    public int MaxAttempts => options.Value.MaxAttempts;

    public RetryDecision Decide(HandleResult result, int attempt)
    {
        if (result.Outcome == HandleOutcome.PermanentFailure)
        {
            return RetryDecision.DeadLetter($"Permanent failure ({result.ErrorCode}): {result.Error}", "permanent_failure");
        }

        var delays = Delays;
        if (attempt > delays.Count)
        {
            return RetryDecision.DeadLetter(
                $"Retries exhausted after {attempt} attempt(s). Last error ({result.ErrorCode}): {result.Error}",
                "retries_exhausted");
        }

        return RetryDecision.RetryAfter(delays[Math.Max(attempt, 1) - 1]);
    }
}
