using System.Text.Json;
using NotificationHub.Contracts;

namespace NotificationHub.Core.Templates;

/// <summary>Raw template parts. <see cref="CacheKey"/> must change whenever the content changes.</summary>
public sealed record TemplateSource(string CacheKey, string? Subject, string TextBody, string? HtmlBody);

/// <summary>Final, channel-ready content.</summary>
public sealed record RenderedContent(string? Subject, string TextBody, string? HtmlBody);

public interface ITemplateRenderer
{
    /// <summary>Parses all parts and returns syntax errors (empty list = valid).</summary>
    IReadOnlyList<string> Validate(string? subject, string textBody, string? htmlBody);

    /// <summary>
    /// Renders all parts with <paramref name="data"/> as the model. Values injected into the HTML part are
    /// HTML-encoded automatically (safe by default). Throws <see cref="TemplateRenderException"/> on
    /// syntax errors or references to undefined variables.
    /// </summary>
    ValueTask<RenderedContent> RenderAsync(
        TemplateSource source,
        Recipient recipient,
        JsonElement? data,
        string? locale,
        CancellationToken cancellationToken);
}
