using System.Globalization;
using System.Net;
using System.Text.Json;
using Microsoft.Extensions.Caching.Memory;
using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Core.Templates;
using Scriban;
using Scriban.Runtime;
using Scriban.Syntax;

namespace NotificationHub.Infrastructure.Templating;

/// <summary>
/// Scriban (Liquid-like) renderer.
/// <list type="bullet">
/// <item>Sandboxed: no .NET object/member access, loop/recursion/output limits.</item>
/// <item>Strict: referencing an undefined variable is an error (no silently empty greetings).</item>
/// <item>Safe by default: every value injected into the HTML part is HTML-encoded.</item>
/// <item>Fast: parsed templates are cached per immutable template version.</item>
/// </list>
/// Globals: all top-level properties of <c>data</c>, plus <c>recipient.name</c> / <c>recipient.address</c>.
/// </summary>
public sealed class ScribanTemplateRenderer(IMemoryCache cache) : ITemplateRenderer
{
    private static readonly TimeSpan ParsedTemplateCacheDuration = TimeSpan.FromHours(1);

    public IReadOnlyList<string> Validate(string? subject, string textBody, string? htmlBody)
    {
        var errors = new List<string>();
        Check("subject", subject);
        Check("textBody", textBody);
        Check("htmlBody", htmlBody);
        return errors;

        void Check(string part, string? text)
        {
            if (string.IsNullOrEmpty(text))
            {
                return;
            }

            var template = Template.Parse(text);
            if (template.HasErrors)
            {
                errors.AddRange(template.Messages.Select(m => $"{part}: {m}"));
            }
        }
    }

    public async ValueTask<RenderedContent> RenderAsync(
        TemplateSource source,
        Recipient recipient,
        JsonElement? data,
        string? locale,
        CancellationToken cancellationToken)
    {
        if (data is { } model && model.ValueKind is not (JsonValueKind.Object or JsonValueKind.Null or JsonValueKind.Undefined))
        {
            throw new TemplateRenderException("Template data must be a JSON object.");
        }

        var culture = ResolveCulture(locale);

        var subject = source.Subject is null
            ? null
            : (await RenderPartAsync(source, "subject", source.Subject, recipient, data, culture, htmlEncode: false)).Trim();

        var text = await RenderPartAsync(source, "text", source.TextBody, recipient, data, culture, htmlEncode: false);

        var html = source.HtmlBody is null
            ? null
            : await RenderPartAsync(source, "html", source.HtmlBody, recipient, data, culture, htmlEncode: true);

        return new RenderedContent(subject, text, html);
    }

    private async ValueTask<string> RenderPartAsync(
        TemplateSource source,
        string part,
        string text,
        Recipient recipient,
        JsonElement? data,
        CultureInfo culture,
        bool htmlEncode)
    {
        var template = cache.GetOrCreate($"scriban:{source.CacheKey}:{part}", entry =>
        {
            entry.SlidingExpiration = ParsedTemplateCacheDuration;
            return Template.Parse(text, $"{source.CacheKey}/{part}");
        })!;

        if (template.HasErrors)
        {
            throw new TemplateRenderException(
                $"Template part '{part}' has syntax errors: {string.Join("; ", template.Messages)}");
        }

        var globals = new ScriptObject
        {
            ["recipient"] = new ScriptObject
            {
                ["address"] = Encode(recipient.Address, htmlEncode),
                ["name"] = Encode(recipient.Name, htmlEncode)
            }
        };

        if (data is { ValueKind: JsonValueKind.Object } model)
        {
            foreach (var property in model.EnumerateObject())
            {
                globals[property.Name] = ToScriptValue(property.Value, htmlEncode);
            }
        }

        var context = new TemplateContext
        {
            StrictVariables = true,
            EnableRelaxedMemberAccess = false,
            LoopLimit = 1_000,
            RecursiveLimit = 64,
            LimitToString = 200_000,
            MemberRenamer = member => member.Name
        };
        context.PushCulture(culture);
        context.PushGlobal(globals);

        try
        {
            return await template.RenderAsync(context);
        }
        catch (ScriptRuntimeException ex)
        {
            throw new TemplateRenderException($"Rendering template part '{part}' failed: {ex.Message}", ex);
        }
        catch (Exception ex) when (ex is InvalidOperationException or ArgumentException or FormatException)
        {
            throw new TemplateRenderException($"Rendering template part '{part}' failed: {ex.Message}", ex);
        }
    }

    private static object? ToScriptValue(JsonElement element, bool htmlEncode)
    {
        switch (element.ValueKind)
        {
            case JsonValueKind.Object:
                var obj = new ScriptObject();
                foreach (var property in element.EnumerateObject())
                {
                    obj[property.Name] = ToScriptValue(property.Value, htmlEncode);
                }

                return obj;

            case JsonValueKind.Array:
                var array = new ScriptArray();
                foreach (var item in element.EnumerateArray())
                {
                    array.Add(ToScriptValue(item, htmlEncode));
                }

                return array;

            case JsonValueKind.String:
                return Encode(element.GetString(), htmlEncode);

            case JsonValueKind.Number:
                if (element.TryGetInt64(out var integer))
                {
                    return integer;
                }

                return element.TryGetDecimal(out var number) ? number : element.GetDouble();

            case JsonValueKind.True:
                return true;

            case JsonValueKind.False:
                return false;

            default:
                return null;
        }
    }

    private static string? Encode(string? value, bool htmlEncode) =>
        htmlEncode && value is not null ? WebUtility.HtmlEncode(value) : value;

    private static CultureInfo ResolveCulture(string? locale)
    {
        if (string.IsNullOrWhiteSpace(locale))
        {
            return CultureInfo.InvariantCulture;
        }

        try
        {
            return CultureInfo.GetCultureInfo(locale);
        }
        catch (CultureNotFoundException)
        {
            return CultureInfo.InvariantCulture;
        }
    }
}
