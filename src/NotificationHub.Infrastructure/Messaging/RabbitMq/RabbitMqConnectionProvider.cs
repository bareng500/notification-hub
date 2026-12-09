using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;

namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

/// <summary>
/// One long-lived, auto-recovering connection per process (RabbitMQ best practice); channels are cheap and per use-case.
/// </summary>
public sealed class RabbitMqConnectionProvider(
    IOptions<RabbitMqOptions> options,
    IHostEnvironment environment,
    ILogger<RabbitMqConnectionProvider> logger) : IAsyncDisposable
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IConnection? _connection;

    public async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken)
    {
        // Once created, the connection recovers by itself (AutomaticRecoveryEnabled); never replace it.
        if (_connection is not null)
        {
            return _connection;
        }

        await _lock.WaitAsync(cancellationToken);
        try
        {
            if (_connection is not null)
            {
                return _connection;
            }

            var factory = CreateFactory(options.Value);
            var clientName = $"{environment.ApplicationName}@{Environment.MachineName}";
            _connection = await factory.CreateConnectionAsync(clientName, cancellationToken);

            _connection.ConnectionShutdownAsync += (_, args) =>
            {
                logger.LogWarning("RabbitMQ connection shut down: {ReplyText} ({Initiator})", args.ReplyText, args.Initiator);
                return Task.CompletedTask;
            };
            _connection.RecoverySucceededAsync += (_, _) =>
            {
                logger.LogInformation("RabbitMQ connection recovered");
                return Task.CompletedTask;
            };

            logger.LogInformation("Connected to RabbitMQ {Endpoint} as {ClientName}", _connection.Endpoint, clientName);
            return _connection;
        }
        finally
        {
            _lock.Release();
        }
    }

    public bool IsConnected => _connection?.IsOpen == true;

    private static ConnectionFactory CreateFactory(RabbitMqOptions o)
    {
        var factory = new ConnectionFactory
        {
            AutomaticRecoveryEnabled = true,
            TopologyRecoveryEnabled = true,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(5),
            RequestedHeartbeat = TimeSpan.FromSeconds(30),
            ConsumerDispatchConcurrency = Math.Max((ushort)1, o.ConsumerConcurrency)
        };

        if (!string.IsNullOrWhiteSpace(o.ConnectionString))
        {
            factory.Uri = new Uri(o.ConnectionString);
        }
        else
        {
            factory.HostName = o.HostName;
            factory.Port = o.Port;
            factory.VirtualHost = o.VirtualHost;
            if (!string.IsNullOrEmpty(o.UserName))
            {
                factory.UserName = o.UserName;
            }

            if (!string.IsNullOrEmpty(o.Password))
            {
                factory.Password = o.Password;
            }

            if (o.UseTls)
            {
                factory.Ssl = new SslOption { Enabled = true, ServerName = o.HostName };
            }
        }

        return factory;
    }

    public async ValueTask DisposeAsync()
    {
        if (_connection is not null)
        {
            try
            {
                await _connection.CloseAsync();
            }
            catch (Exception ex)
            {
                logger.LogDebug(ex, "Error while closing the RabbitMQ connection");
            }

            await _connection.DisposeAsync();
        }

        _lock.Dispose();
    }
}
