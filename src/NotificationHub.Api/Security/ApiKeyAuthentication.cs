using System.Security.Claims;
using System.Security.Cryptography;
using System.Text;
using System.Text.Encodings.Web;
using Microsoft.AspNetCore.Authentication;
using Microsoft.AspNetCore.Mvc;
using Microsoft.Extensions.Options;

namespace NotificationHub.Api.Security;

/// <summary>One calling application (CRM, e-commerce backend, ERP, ...).</summary>
public sealed class ApiKeyClient
{
    public string ClientId { get; set; } = string.Empty;

    /// <summary>SHA-256 (hex) of the key — preferred: the plaintext key never needs to be stored.</summary>
    public string? KeyHash { get; set; }

    /// <summary>Plaintext key (only for local development; inject via environment variables / secret store).</summary>
    public string? Key { get; set; }

    /// <summary>notifications:send, notifications:read, templates:manage, admin.</summary>
    public List<string> Scopes { get; set; } = [];
}

public sealed class ApiKeyStoreOptions
{
    public const string SectionName = "Authentication";

    public List<ApiKeyClient> ApiKeys { get; set; } = [];
}

public static class ApiKeyDefaults
{
    public const string Scheme = "ApiKey";
    public const string HeaderName = "X-Api-Key";
    public const string ScopeClaim = "scope";
}

public static class Scopes
{
    public const string Send = "notifications:send";
    public const string Read = "notifications:read";
    public const string Templates = "templates:manage";
    public const string Admin = "admin";
}

public static class Policies
{
    public const string Send = "notifications.send";
    public const string Read = "notifications.read";
    public const string Templates = "templates.manage";
    public const string Admin = "admin";
}

/// <summary>
/// Service-to-service authentication with API keys. Keys are compared as SHA-256 digests in constant time,
/// and each key maps to a client id (used for idempotency, data isolation, metrics and rate limiting).
/// </summary>
public sealed class ApiKeyAuthenticationHandler(
    IOptionsMonitor<AuthenticationSchemeOptions> options,
    ILoggerFactory logger,
    UrlEncoder encoder,
    IOptionsMonitor<ApiKeyStoreOptions> keyStore)
    : AuthenticationHandler<AuthenticationSchemeOptions>(options, logger, encoder)
{
    protected override Task<AuthenticateResult> HandleAuthenticateAsync()
    {
        if (!Request.Headers.TryGetValue(ApiKeyDefaults.HeaderName, out var values) || string.IsNullOrWhiteSpace(values.ToString()))
        {
            return Task.FromResult(AuthenticateResult.NoResult());
        }

        var presentedHash = SHA256.HashData(Encoding.UTF8.GetBytes(values.ToString()));

        foreach (var client in keyStore.CurrentValue.ApiKeys)
        {
            var expectedHash = ExpectedHash(client);
            if (expectedHash is null || !CryptographicOperations.FixedTimeEquals(expectedHash, presentedHash))
            {
                continue;
            }

            var claims = new List<Claim>
            {
                new(ClaimTypes.NameIdentifier, client.ClientId),
                new(ClaimTypes.Name, client.ClientId)
            };
            claims.AddRange(client.Scopes.Select(scope => new Claim(ApiKeyDefaults.ScopeClaim, scope)));

            var principal = new ClaimsPrincipal(new ClaimsIdentity(claims, Scheme.Name));
            return Task.FromResult(AuthenticateResult.Success(new AuthenticationTicket(principal, Scheme.Name)));
        }

        return Task.FromResult(AuthenticateResult.Fail("Invalid API key."));
    }

    protected override async Task HandleChallengeAsync(AuthenticationProperties properties)
    {
        Response.StatusCode = StatusCodes.Status401Unauthorized;
        Response.Headers.WWWAuthenticate = $"{ApiKeyDefaults.Scheme} header=\"{ApiKeyDefaults.HeaderName}\"";
        await Response.WriteAsJsonAsync(new ProblemDetails
        {
            Status = StatusCodes.Status401Unauthorized,
            Title = "Unauthorized",
            Detail = $"A valid API key must be sent in the '{ApiKeyDefaults.HeaderName}' header."
        });
    }

    protected override async Task HandleForbiddenAsync(AuthenticationProperties properties)
    {
        Response.StatusCode = StatusCodes.Status403Forbidden;
        await Response.WriteAsJsonAsync(new ProblemDetails
        {
            Status = StatusCodes.Status403Forbidden,
            Title = "Forbidden",
            Detail = "The API key does not have the scope required for this operation."
        });
    }

    private static byte[]? ExpectedHash(ApiKeyClient client)
    {
        if (!string.IsNullOrWhiteSpace(client.KeyHash))
        {
            try
            {
                return Convert.FromHexString(client.KeyHash.Trim());
            }
            catch (FormatException)
            {
                return null;
            }
        }

        return string.IsNullOrEmpty(client.Key) ? null : SHA256.HashData(Encoding.UTF8.GetBytes(client.Key));
    }
}

public static class SecurityServiceCollectionExtensions
{
    public static IServiceCollection AddApiKeyAuthentication(this IServiceCollection services, IConfiguration configuration)
    {
        services.AddOptions<ApiKeyStoreOptions>()
            .Bind(configuration.GetSection(ApiKeyStoreOptions.SectionName))
            .Validate(o => o.ApiKeys.All(k => !string.IsNullOrWhiteSpace(k.ClientId)), "Every API key needs a ClientId.")
            .ValidateOnStart();

        services.AddAuthentication(ApiKeyDefaults.Scheme)
            .AddScheme<AuthenticationSchemeOptions, ApiKeyAuthenticationHandler>(ApiKeyDefaults.Scheme, _ => { });

        services.AddAuthorizationBuilder()
            .AddPolicy(Policies.Send, p => p.RequireClaim(ApiKeyDefaults.ScopeClaim, Scopes.Send, Scopes.Admin))
            .AddPolicy(Policies.Read, p => p.RequireClaim(ApiKeyDefaults.ScopeClaim, Scopes.Read, Scopes.Send, Scopes.Admin))
            .AddPolicy(Policies.Templates, p => p.RequireClaim(ApiKeyDefaults.ScopeClaim, Scopes.Templates, Scopes.Admin))
            .AddPolicy(Policies.Admin, p => p.RequireClaim(ApiKeyDefaults.ScopeClaim, Scopes.Admin));

        return services;
    }

    public static string GetClientId(this ClaimsPrincipal user) =>
        user.FindFirstValue(ClaimTypes.NameIdentifier) ?? throw new InvalidOperationException("Unauthenticated request.");

    public static bool IsAdmin(this ClaimsPrincipal user) => user.HasClaim(ApiKeyDefaults.ScopeClaim, Scopes.Admin);

    /// <summary>Non-admin clients only ever see their own notifications.</summary>
    public static string? ClientScope(this ClaimsPrincipal user) => user.IsAdmin() ? null : user.GetClientId();
}
