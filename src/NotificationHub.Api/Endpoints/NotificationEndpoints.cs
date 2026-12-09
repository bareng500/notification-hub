using Microsoft.AspNetCore.Http.HttpResults;
using Microsoft.AspNetCore.Mvc;
using NotificationHub.Api.Http;
using NotificationHub.Api.Models;
using NotificationHub.Api.Security;
using NotificationHub.Api.Validation;
using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Notifications;

namespace NotificationHub.Api.Endpoints;

public static class NotificationEndpoints
{
    public const string IdempotencyHeader = "Idempotency-Key";

    public static IEndpointRouteBuilder MapNotificationEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/notifications")
            .WithTags("Notifications")
            .RequireRateLimiting(RateLimitingExtensions.PerClientPolicy);

        group.MapPost("/", SendAsync)
            .RequireAuthorization(Policies.Send)
            .WithValidation<SendNotificationRequest>()
            .WithName("SendNotification")
            .WithSummary("Accept a notification for asynchronous delivery")
            .WithDescription(
                "Persists the notification and its outbox record atomically and returns 202. " +
                "Send an 'Idempotency-Key' header to make retries of this call safe. " +
                "Set 'scheduledAt' to deliver later.")
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);

        group.MapPost("/batch", SendBatchAsync)
            .RequireAuthorization(Policies.Send)
            .WithValidation<BatchSendRequest>()
            .WithName("SendNotificationBatch")
            .WithSummary("Accept up to N notifications in one call (per-item results)");

        group.MapGet("/{id:guid}", GetAsync)
            .RequireAuthorization(Policies.Read)
            .WithName("GetNotification")
            .WithSummary("Get status and delivery attempts of a notification");

        group.MapGet("/", SearchAsync)
            .RequireAuthorization(Policies.Read)
            .WithName("SearchNotifications")
            .WithSummary("Search notifications (status, channel, recipient, correlation id, date range)");

        group.MapPost("/{id:guid}/cancel", CancelAsync)
            .RequireAuthorization(Policies.Send)
            .WithName("CancelNotification")
            .WithSummary("Cancel a scheduled/queued notification that has not been delivered yet");

        group.MapPost("/{id:guid}/resend", ResendAsync)
            .RequireAuthorization(Policies.Send)
            .WithName("ResendNotification")
            .WithSummary("Re-enqueue a dead-lettered notification (e.g. after fixing provider credentials)");

        return app;
    }

    private static async Task<Results<Accepted<NotificationAcceptedResponse>, Ok<NotificationAcceptedResponse>, BadRequest<ProblemDetails>>> SendAsync(
        SendNotificationRequest request,
        [FromHeader(Name = IdempotencyHeader)] string? idempotencyKey,
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken)
    {
        if (idempotencyKey is { Length: > 200 })
        {
            return TypedResults.BadRequest(new ProblemDetails
            {
                Title = "Invalid Idempotency-Key",
                Detail = "The Idempotency-Key header is limited to 200 characters.",
                Status = StatusCodes.Status400BadRequest
            });
        }

        var command = request.ToCommand(
            http.User.GetClientId(),
            idempotencyKey ?? request.IdempotencyKey,
            request.CorrelationId ?? http.GetCorrelationId());

        var result = await service.AcceptAsync(command, cancellationToken);
        var body = NotificationAcceptedResponse.From(result.Notification, result.IsReplay);

        if (result.IsReplay)
        {
            http.Response.Headers["Idempotent-Replayed"] = "true";
            return TypedResults.Ok(body);
        }

        return TypedResults.Accepted($"/api/v1/notifications/{result.Notification.Id}", body);
    }

    private static async Task<Ok<BatchSendResponse>> SendBatchAsync(
        BatchSendRequest request,
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken)
    {
        var clientId = http.User.GetClientId();
        var correlationId = http.GetCorrelationId();
        var results = new List<BatchItemResult>(request.Items.Count);

        for (var index = 0; index < request.Items.Count; index++)
        {
            var item = request.Items[index];
            try
            {
                var accepted = await service.AcceptAsync(
                    item.ToCommand(clientId, item.IdempotencyKey, item.CorrelationId ?? correlationId),
                    cancellationToken);
                results.Add(new BatchItemResult(
                    index, accepted.Notification.Id, accepted.Notification.Status.ToString(), accepted.IsReplay, null));
            }
            catch (NotificationHubException ex)
            {
                results.Add(new BatchItemResult(index, null, null, false, new BatchItemError(ex.ErrorCode, ex.Message)));
            }
        }

        var failed = results.Count(r => r.Error is not null);
        return TypedResults.Ok(new BatchSendResponse(results.Count - failed, failed, results));
    }

    private static async Task<Ok<NotificationResponse>> GetAsync(
        Guid id,
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken)
    {
        var notification = await service.GetAsync(id, http.User.ClientScope(), cancellationToken);
        return TypedResults.Ok(NotificationResponse.From(notification, includeAttempts: true));
    }

    private static async Task<Results<Ok<PagedResponse<NotificationResponse>>, ValidationProblem>> SearchAsync(
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken,
        string? status = null,
        string? channel = null,
        string? recipient = null,
        string? correlationId = null,
        string? clientId = null,
        DateTimeOffset? from = null,
        DateTimeOffset? to = null,
        int page = 1,
        int pageSize = 50)
    {
        var errors = new Dictionary<string, string[]>();

        NotificationStatus? parsedStatus = null;
        if (!string.IsNullOrWhiteSpace(status))
        {
            if (Enum.TryParse<NotificationStatus>(status, ignoreCase: true, out var s))
            {
                parsedStatus = s;
            }
            else
            {
                errors["status"] = [$"Unknown status. Allowed: {string.Join(", ", Enum.GetNames<NotificationStatus>())}."];
            }
        }

        NotificationChannel? parsedChannel = null;
        if (!string.IsNullOrWhiteSpace(channel))
        {
            if (Enum.TryParse<NotificationChannel>(channel, ignoreCase: true, out var c))
            {
                parsedChannel = c;
            }
            else
            {
                errors["channel"] = [$"Unknown channel. Allowed: {string.Join(", ", Enum.GetNames<NotificationChannel>())}."];
            }
        }

        if (errors.Count > 0)
        {
            return TypedResults.ValidationProblem(errors);
        }

        // Non-admin callers are always restricted to their own notifications.
        var scope = http.User.ClientScope() ?? clientId;

        var result = await service.SearchAsync(
            new NotificationQuery(scope, parsedStatus, parsedChannel, recipient, correlationId, from, to, page, pageSize),
            cancellationToken);

        return TypedResults.Ok(PagedResponse<NotificationResponse>.From(result, n => NotificationResponse.From(n, includeAttempts: false)));
    }

    private static async Task<NoContent> CancelAsync(
        Guid id,
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken)
    {
        await service.CancelAsync(id, http.User.ClientScope(), cancellationToken);
        return TypedResults.NoContent();
    }

    private static async Task<Accepted<NotificationAcceptedResponse>> ResendAsync(
        Guid id,
        HttpContext http,
        NotificationService service,
        CancellationToken cancellationToken)
    {
        var notification = await service.ResendAsync(id, http.User.ClientScope(), cancellationToken);
        return TypedResults.Accepted(
            $"/api/v1/notifications/{notification.Id}",
            NotificationAcceptedResponse.From(notification, replay: false));
    }
}
