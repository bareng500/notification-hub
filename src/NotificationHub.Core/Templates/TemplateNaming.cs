using System.Text.RegularExpressions;

namespace NotificationHub.Core.Templates;

public static partial class TemplateKeys
{
    public const int MaxLength = 100;

    public static string Normalize(string key) => key.Trim().ToLowerInvariant();

    public static bool IsValid(string? key) => key is not null && KeyPattern().IsMatch(Normalize(key));

    [GeneratedRegex("^[a-z0-9][a-z0-9._-]{0,99}$", RegexOptions.CultureInvariant)]
    private static partial Regex KeyPattern();
}

/// <summary>Culture-independent BCP-47 helpers (no ICU dependency).</summary>
public static partial class LocaleNames
{
    /// <summary>"tr_tr" / "TR-tr" → "tr-TR", "EN" → "en".</summary>
    public static string Normalize(string locale)
    {
        var parts = locale.Trim().Replace('_', '-').Split('-', StringSplitOptions.RemoveEmptyEntries);
        if (parts.Length == 0)
        {
            return string.Empty;
        }

        parts[0] = parts[0].ToLowerInvariant();
        for (var i = 1; i < parts.Length; i++)
        {
            parts[i] = parts[i].Length == 2 ? parts[i].ToUpperInvariant() : parts[i];
        }

        return string.Join('-', parts);
    }

    public static bool IsValid(string? locale) => locale is not null && LocalePattern().IsMatch(locale.Trim());

    /// <summary>
    /// Resolution order for a requested locale: exact → neutral language → default → default neutral.
    /// e.g. ("de-AT", "tr-TR") → ["de-AT", "de", "tr-TR", "tr"].
    /// </summary>
    public static IReadOnlyList<string> FallbackChain(string? requested, string defaultLocale)
    {
        var chain = new List<string>(4);
        Add(requested);
        Add(defaultLocale);
        return chain;

        void Add(string? locale)
        {
            if (string.IsNullOrWhiteSpace(locale))
            {
                return;
            }

            var normalized = Normalize(locale);
            if (!chain.Contains(normalized, StringComparer.OrdinalIgnoreCase))
            {
                chain.Add(normalized);
            }

            var dash = normalized.IndexOf('-');
            if (dash > 0)
            {
                var neutral = normalized[..dash];
                if (!chain.Contains(neutral, StringComparer.OrdinalIgnoreCase))
                {
                    chain.Add(neutral);
                }
            }
        }
    }

    [GeneratedRegex("^[A-Za-z]{2,3}([-_][A-Za-z0-9]{2,8})*$", RegexOptions.CultureInvariant)]
    private static partial Regex LocalePattern();
}
