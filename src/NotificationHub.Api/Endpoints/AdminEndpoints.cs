using Microsoft.AspNetCore.Http.HttpResults;
using NotificationHub.Api.Security;
using NotificationHub.Contracts;
using NotificationHub.Core.Messaging;

namespace NotificationHub.Api.Endpoints;

public static class AdminEndpoints
{
    public static IEndpointRouteBuilder MapAdminEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/admin")
            .WithTags("Administration")
            .RequireAuthorization(Policies.Admin);

        group.MapGet("/dead-letters", GetDeadLetterStatsAsync)
            .WithName("GetDeadLetterStats")
            .WithSummary("Number of dead-lettered messages per channel");

        group.MapPost("/dead-letters/{channel}/replay", ReplayDeadLettersAsync)
            .WithName("ReplayDeadLetters")
            .WithSummary("Move dead-lettered messages back to the main queue/topic with a fresh retry budget");

        return app;
    }

    private static async Task<Ok<IReadOnlyList<DeadLetterStats>>> GetDeadLetterStatsAsync(
        IDeadLetterManager deadLetters,
        CancellationToken cancellationToken)
    {
        var stats = new List<DeadLetterStats>();
        foreach (var channel in Enum.GetValues<NotificationChannel>())
        {
            stats.Add(await deadLetters.GetStatsAsync(channel, cancellationToken));
        }

        return TypedResults.Ok<IReadOnlyList<DeadLetterStats>>(stats);
    }

    private static async Task<Results<Ok<DeadLetterReplayResult>, ValidationProblem>> ReplayDeadLettersAsync(
        string channel,
        IDeadLetterManager deadLetters,
        ILoggerFactory loggerFactory,
        HttpContext http,
        CancellationToken cancellationToken,
        int max = 100)
    {
        if (!Enum.TryParse<NotificationChannel>(channel, ignoreCase: true, out var parsed))
        {
            return TypedResults.ValidationProblem(new Dictionary<string, string[]>
            {
                ["channel"] = [$"Unknown channel. Allowed: {string.Join(", ", Enum.GetNames<NotificationChannel>())}."]
            });
        }

        if (max is < 1 or > 10_000)
        {
            return TypedResults.ValidationProblem(new Dictionary<string, string[]>
            {
                ["max"] = ["max must be between 1 and 10000."]
            });
        }

        var result = await deadLetters.ReplayAsync(parsed, max, cancellationToken);
        var logger = loggerFactory.CreateLogger("NotificationHub.Admin");
        logger.LogWarning(
            "Admin {ClientId} replayed {Count} dead-lettered {Channel} message(s)",
            http.User.GetClientId(), result.Replayed, parsed);

        return TypedResults.Ok(result);
    }
}
