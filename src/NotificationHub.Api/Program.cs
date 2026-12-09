using System.Text.Json;
using System.Text.Json.Serialization;
using FluentValidation;
using NotificationHub.Api.Endpoints;
using NotificationHub.Api.Http;
using NotificationHub.Api.Security;
using NotificationHub.Core;
using NotificationHub.Infrastructure.Hosting;
using NotificationHub.Infrastructure.Messaging;
using NotificationHub.Infrastructure.Persistence;
using Scalar.AspNetCore;

var builder = WebApplication.CreateBuilder(args);

builder.AddNotificationObservability("notification-api");

builder.Services
    .AddNotificationPersistence(builder.Configuration)
    .AddNotificationTemplating()
    .AddNotificationMessaging(builder.Configuration)
    .AddOutboxRelay(builder.Configuration)
    .AddNotificationCore();

builder.Services.AddApiKeyAuthentication(builder.Configuration);
builder.Services.AddNotificationRateLimiting(builder.Configuration);
builder.Services.AddValidatorsFromAssemblyContaining<Program>();
builder.Services.AddProblemDetails();
builder.Services.AddExceptionHandler<ApiExceptionHandler>();
builder.Services.AddOpenApi();
builder.Services.ConfigureHttpJsonOptions(options =>
{
    options.SerializerOptions.DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull;
    options.SerializerOptions.Converters.Add(new JsonStringEnumConverter(JsonNamingPolicy.CamelCase));
});
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(30));

var app = builder.Build();

app.UseExceptionHandler();
app.UseStatusCodePages();
app.UseMiddleware<CorrelationIdMiddleware>();
app.UseAuthentication();
app.UseAuthorization();
app.UseRateLimiter();

if (app.Configuration.GetValue("Api:EnableDocs", true))
{
    app.MapOpenApi().AllowAnonymous();
    app.MapScalarApiReference(options => options.Title = "NotificationHub API").AllowAnonymous();
    app.MapGet("/", () => Results.Redirect("/scalar/v1")).ExcludeFromDescription().AllowAnonymous();
}

app.MapNotificationHealthEndpoints();
app.MapNotificationEndpoints();
app.MapTemplateEndpoints();
app.MapAdminEndpoints();

await app.Services.InitializeNotificationDatabaseAsync();
await app.RunAsync();

/// <summary>Entry point marker (enables WebApplicationFactory-based integration tests).</summary>
public partial class Program
{
}
