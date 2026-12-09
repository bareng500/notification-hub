using System.Diagnostics;
using System.Globalization;
using System.Text.Json;
using System.Threading.RateLimiting;
using Microsoft.AspNetCore.Diagnostics;
using Microsoft.AspNetCore.Mvc;
using NotificationHub.Core;
using NotificationHub.Core.Templates;

namespace NotificationHub.Api.Http;

/// <summary>Propagates/creates X-Correlation-Id and adds it to every log scope and response.</summary>
public sealed class CorrelationIdMiddleware(RequestDelegate next, ILogger<CorrelationIdMiddleware> logger)
{
    public const string HeaderName = "X-Correlation-Id";

    public async Task InvokeAsync(HttpContext context)
    {
        var correlationId = context.Request.Headers[HeaderName].FirstOrDefault();
        if (string.IsNullOrWhiteSpace(correlationId) || correlationId.Length > 200)
        {
            correlationId = Activity.Current?.TraceId.ToString() ?? context.TraceIdentifier;
        }

        context.Items[HeaderName] = correlationId;
        context.Response.OnStarting(() =>
        {
            context.Response.Headers[HeaderName] = correlationId;
            return Task.CompletedTask;
        });

        using (logger.BeginScope(new Dictionary<string, object> { ["CorrelationId"] = correlationId }))
        {
            await next(context);
        }
    }
}

public static class HttpContextExtensions
{
    public static string GetCorrelationId(this HttpContext context) =>
        context.Items[CorrelationIdMiddleware.HeaderName] as string ?? context.TraceIdentifier;
}

/// <summary>Maps domain exceptions to RFC 9457 problem details with a stable machine-readable errorCode.</summary>
public sealed class ApiExceptionHandler(IProblemDetailsService problemDetails, ILogger<ApiExceptionHandler> logger) : IExceptionHandler
{
    public async ValueTask<bool> TryHandleAsync(HttpContext httpContext, Exception exception, CancellationToken cancellationToken)
    {
        var (status, title, code) = exception switch
        {
            NotificationNotFoundException e => (StatusCodes.Status404NotFound, "Notification not found", e.ErrorCode),
            TemplateVersionNotFoundException e => (StatusCodes.Status404NotFound, "Template not found", e.ErrorCode),
            TemplateNotFoundException e => (StatusCodes.Status422UnprocessableEntity, "Template not found", e.ErrorCode),
            TemplateValidationException e => (StatusCodes.Status422UnprocessableEntity, "Template is invalid", e.ErrorCode),
            TemplateRenderException e => (StatusCodes.Status422UnprocessableEntity, "Template could not be rendered with the supplied data", e.ErrorCode),
            InvalidNotificationStateException e => (StatusCodes.Status409Conflict, "Invalid notification state", e.ErrorCode),
            NotificationHubException e => (StatusCodes.Status400BadRequest, "Request could not be processed", e.ErrorCode),
            BadHttpRequestException e => (e.StatusCode, "Bad request", "bad_request"),
            JsonException => (StatusCodes.Status400BadRequest, "Malformed JSON", "malformed_json"),
            _ => (StatusCodes.Status500InternalServerError, "Unexpected error", "internal_error")
        };

        if (status >= StatusCodes.Status500InternalServerError)
        {
            logger.LogError(exception, "Unhandled exception");
        }
        else
        {
            logger.LogInformation("Request rejected with {ErrorCode}: {Message}", code, exception.Message);
        }

        var problem = new ProblemDetails
        {
            Status = status,
            Title = title,
            Detail = status >= StatusCodes.Status500InternalServerError ? "An unexpected error occurred." : exception.Message,
            Type = $"https://httpstatuses.io/{status}",
            Instance = httpContext.Request.Path
        };
        problem.Extensions["errorCode"] = code;
        problem.Extensions["correlationId"] = httpContext.GetCorrelationId();
        if (exception is TemplateValidationException validation)
        {
            problem.Extensions["errors"] = validation.Errors;
        }

        httpContext.Response.StatusCode = status;
        return await problemDetails.TryWriteAsync(new ProblemDetailsContext
        {
            HttpContext = httpContext,
            ProblemDetails = problem,
            Exception = exception
        });
    }
}

public sealed class RateLimitingOptions
{
    public const string SectionName = "RateLimiting";

    public int PermitLimit { get; set; } = 600;
    public TimeSpan Window { get; set; } = TimeSpan.FromMinutes(1);
}

public static class RateLimitingExtensions
{
    public const string PerClientPolicy = "per-client";

    /// <summary>Fixed-window limit per API client (falls back to remote IP for anonymous calls).</summary>
    public static IServiceCollection AddNotificationRateLimiting(this IServiceCollection services, IConfiguration configuration)
    {
        var settings = configuration.GetSection(RateLimitingOptions.SectionName).Get<RateLimitingOptions>() ?? new RateLimitingOptions();

        services.AddRateLimiter(options =>
        {
            options.RejectionStatusCode = StatusCodes.Status429TooManyRequests;
            options.AddPolicy(PerClientPolicy, context => RateLimitPartition.GetFixedWindowLimiter(
                context.User.Identity?.Name ?? context.Connection.RemoteIpAddress?.ToString() ?? "anonymous",
                _ => new FixedWindowRateLimiterOptions
                {
                    PermitLimit = settings.PermitLimit,
                    Window = settings.Window,
                    QueueLimit = 0,
                    AutoReplenishment = true
                }));
            options.OnRejected = (context, _) =>
            {
                if (context.Lease.TryGetMetadata(MetadataName.RetryAfter, out var retryAfter))
                {
                    context.HttpContext.Response.Headers.RetryAfter =
                        ((int)retryAfter.TotalSeconds).ToString(CultureInfo.InvariantCulture);
                }

                return ValueTask.CompletedTask;
            };
        });

        return services;
    }
}
