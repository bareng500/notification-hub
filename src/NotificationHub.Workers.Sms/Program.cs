using NotificationHub.Contracts;
using NotificationHub.Core;
using NotificationHub.Infrastructure.Hosting;
using NotificationHub.Infrastructure.Messaging;
using NotificationHub.Workers.Sms;

var builder = WebApplication.CreateBuilder(args);

builder.AddNotificationObservability("notification-sms-worker");

builder.Services
    .AddNotificationPersistence(builder.Configuration)
    .AddNotificationTemplating()
    .AddNotificationMessaging(builder.Configuration)
    .AddNotificationDeliveryPipeline()
    .AddSmsChannel(builder.Configuration)
    .AddChannelWorker(NotificationChannel.Sms);

// Must exceed Messaging:RabbitMq:ShutdownTimeout so in-flight SMS can finish on rolling deploys.
builder.Services.Configure<HostOptions>(options => options.ShutdownTimeout = TimeSpan.FromSeconds(40));

var app = builder.Build();

app.MapNotificationHealthEndpoints();
app.MapGet("/", () => Results.Ok(new { service = "notification-sms-worker", channel = "sms" }));

await app.RunAsync();
