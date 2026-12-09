using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Infrastructure.Hosting;
using NotificationHub.Infrastructure.Messaging;
using NotificationHub.Workers.Email;

var builder = WebApplication.CreateBuilder(args);

builder.AddNotificationObservability("notification-email-worker");

builder.Services
    .AddNotificationPersistence(builder.Configuration)
    .AddNotificationTemplating()
    .AddNotificationMessaging(builder.Configuration)
    .AddNotificationDeliveryPipeline()
    .AddEmailChannel(builder.Configuration)
    .AddChannelWorker(NotificationChannel.Email);

// Must exceed Messaging:RabbitMq:ShutdownTimeout so in-flight e-mails can finish on rolling deploys.
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(40));

var app = builder.Build();

app.MapNotificationHealthEndpoints();
app.MapGet("/", () => Results.Ok(new { service = "notification-email-worker", channel = "email" }));

await app.RunAsync();
