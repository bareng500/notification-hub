using System.Text.Json;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using NotificationHub.Contracts;
using NotificationHub.Core.Domain;
using NotificationHub.Core.Notifications;

namespace NotificationHub.Core.Templates;

/// <summary>Template management use cases (versioning, activation/rollback, preview).</summary>
public sealed class TemplateService(
    ITemplateRepository templates,
    ITemplateRenderer renderer,
    IOptions<NotificationOptions> options,
    ILogger<TemplateService> logger)
{
    public async Task<NotificationTemplate> CreateVersionAsync(NewTemplateVersion command, CancellationToken cancellationToken)
    {
        var errors = new List<string>();

        if (!TemplateKeys.IsValid(command.Key))
        {
            errors.Add("Key must match ^[a-z0-9][a-z0-9._-]{0,99}$.");
        }

        if (!LocaleNames.IsValid(command.Locale))
        {
            errors.Add($"Locale '{command.Locale}' is not a valid BCP-47 tag (e.g. 'tr-TR').");
        }

        if (command.Channel == NotificationChannel.Email && string.IsNullOrWhiteSpace(command.Subject))
        {
            errors.Add("E-mail templates require a subject.");
        }

        if (command.Channel == NotificationChannel.Sms && !string.IsNullOrWhiteSpace(command.HtmlBody))
        {
            errors.Add("SMS templates cannot have an HTML body.");
        }

        errors.AddRange(renderer.Validate(command.Subject, command.TextBody, command.HtmlBody));

        if (errors.Count > 0)
        {
            throw new TemplateValidationException(errors);
        }

        var created = await templates.CreateVersionAsync(command, cancellationToken);
        logger.LogInformation(
            "Template {TemplateKey} ({Channel}/{Locale}) version {Version} created (active: {IsActive})",
            created.Key, created.Channel, created.Locale, created.Version, created.IsActive);
        return created;
    }

    public async Task<NotificationTemplate> ActivateAsync(Guid id, CancellationToken cancellationToken)
    {
        var activated = await templates.ActivateAsync(id, cancellationToken)
            ?? throw new TemplateVersionNotFoundException(id);

        logger.LogInformation(
            "Template {TemplateKey} ({Channel}/{Locale}) version {Version} activated",
            activated.Key, activated.Channel, activated.Locale, activated.Version);
        return activated;
    }

    /// <summary>Renders an existing template version (by id) or the active one (by key) with sample data.</summary>
    public async Task<RenderedContent> PreviewAsync(
        Guid? templateId,
        string? key,
        NotificationChannel channel,
        string? locale,
        Recipient recipient,
        JsonElement? data,
        CancellationToken cancellationToken)
    {
        NotificationTemplate? template;
        if (templateId is { } id)
        {
            template = await templates.GetAsync(id, cancellationToken);
            if (template is null)
            {
                throw new TemplateVersionNotFoundException(id);
            }
        }
        else
        {
            var chain = LocaleNames.FallbackChain(locale, options.Value.DefaultLocale);
            template = await templates.ResolveActiveAsync(key!, channel, chain, cancellationToken)
                ?? throw new TemplateNotFoundException(key!, channel, locale);
        }

        return await renderer.RenderAsync(template.ToSource(), recipient, data, template.Locale, cancellationToken);
    }
}

public sealed class TemplateVersionNotFoundException(Guid id)
    : NotificationHubException("template_not_found", $"Template version '{id}' was not found.");
