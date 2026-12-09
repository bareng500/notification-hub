using Microsoft.AspNetCore.Http.HttpResults;
using NotificationHub.Api.Http;
using NotificationHub.Api.Models;
using NotificationHub.Api.Security;
using NotificationHub.Api.Validation;
using NotificationHub.Contracts;
using NotificationHub.Core.Templates;

namespace NotificationHub.Api.Endpoints;

public static class TemplateEndpoints
{
    public static IEndpointRouteBuilder MapTemplateEndpoints(this IEndpointRouteBuilder app)
    {
        var group = app.MapGroup("/api/v1/templates")
            .WithTags("Templates")
            .RequireAuthorization(Policies.Templates)
            .RequireRateLimiting(RateLimitingExtensions.PerClientPolicy);

        group.MapGet("/", ListAsync)
            .WithName("ListTemplates")
            .WithSummary("List template versions (filter by key, channel, locale, active)");

        group.MapGet("/{id:guid}", GetAsync)
            .WithName("GetTemplate")
            .WithSummary("Get a specific template version");

        group.MapPost("/", CreateAsync)
            .WithValidation<CreateTemplateRequest>()
            .WithName("CreateTemplateVersion")
            .WithSummary("Create a new immutable version of a template (key + channel + locale)")
            .WithDescription("Version numbers are assigned automatically. With 'activate: true' the new version becomes live immediately; queued notifications keep the version they were accepted with.")
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);

        group.MapPost("/{id:guid}/activate", ActivateAsync)
            .WithName("ActivateTemplateVersion")
            .WithSummary("Activate a version (roll forward or roll back)");

        group.MapPost("/preview", PreviewAsync)
            .WithValidation<TemplatePreviewRequest>()
            .WithName("PreviewTemplate")
            .WithSummary("Render a template with sample data without sending anything")
            .ProducesProblem(StatusCodes.Status422UnprocessableEntity);

        return app;
    }

    private static async Task<Results<Ok<IReadOnlyList<TemplateResponse>>, ValidationProblem>> ListAsync(
        ITemplateRepository templates,
        CancellationToken cancellationToken,
        string? key = null,
        string? channel = null,
        string? locale = null,
        bool activeOnly = false)
    {
        NotificationChannel? parsedChannel = null;
        if (!string.IsNullOrWhiteSpace(channel))
        {
            if (!Enum.TryParse<NotificationChannel>(channel, ignoreCase: true, out var c))
            {
                return TypedResults.ValidationProblem(new Dictionary<string, string[]>
                {
                    ["channel"] = [$"Unknown channel. Allowed: {string.Join(", ", Enum.GetNames<NotificationChannel>())}."]
                });
            }

            parsedChannel = c;
        }

        var items = await templates.ListAsync(key, parsedChannel, locale, activeOnly, cancellationToken);
        return TypedResults.Ok<IReadOnlyList<TemplateResponse>>(items.Select(TemplateResponse.From).ToList());
    }

    private static async Task<Results<Ok<TemplateResponse>, NotFound>> GetAsync(
        Guid id,
        ITemplateRepository templates,
        CancellationToken cancellationToken)
    {
        var template = await templates.GetAsync(id, cancellationToken);
        return template is null ? TypedResults.NotFound() : TypedResults.Ok(TemplateResponse.From(template));
    }

    private static async Task<Created<TemplateResponse>> CreateAsync(
        CreateTemplateRequest request,
        HttpContext http,
        TemplateService service,
        CancellationToken cancellationToken)
    {
        var created = await service.CreateVersionAsync(
            new NewTemplateVersion(
                request.Key,
                request.Channel,
                request.Locale,
                request.Subject,
                request.TextBody,
                request.HtmlBody,
                request.Description,
                http.User.GetClientId(),
                request.Activate),
            cancellationToken);

        return TypedResults.Created($"/api/v1/templates/{created.Id}", TemplateResponse.From(created));
    }

    private static async Task<Ok<TemplateResponse>> ActivateAsync(
        Guid id,
        TemplateService service,
        CancellationToken cancellationToken)
    {
        var activated = await service.ActivateAsync(id, cancellationToken);
        return TypedResults.Ok(TemplateResponse.From(activated));
    }

    private static async Task<Ok<TemplatePreviewResponse>> PreviewAsync(
        TemplatePreviewRequest request,
        TemplateService service,
        CancellationToken cancellationToken)
    {
        var recipient = request.Recipient is null
            ? new Recipient("preview@example.com", "Preview User")
            : new Recipient(request.Recipient.Address, request.Recipient.Name);

        var rendered = await service.PreviewAsync(
            request.TemplateId, request.Key, request.Channel, request.Locale, recipient, request.Data, cancellationToken);

        return TypedResults.Ok(TemplatePreviewResponse.From(rendered));
    }
}
