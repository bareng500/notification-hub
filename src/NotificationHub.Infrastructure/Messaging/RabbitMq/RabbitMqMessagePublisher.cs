using System.Collections;
using System.Globalization;
using System.Text;
using Microsoft.Extensions.Logging;
using NotificationHub.Contracts;
using NotificationHub.Core.Messaging;
using RabbitMQ.Client;

namespace NotificationHub.Infrastructure.Messaging.RabbitMq;

/// <summary>
/// Publisher with publisher confirms + mandatory routing: <see cref="PublishAsync(OutboundMessage, CancellationToken)"/>
/// only returns once the broker has persisted the message, and throws if it was nacked or unroutable.
/// </summary>
public sealed class RabbitMqMessagePublisher(
    RabbitMqConnectionProvider connections,
    RabbitMqTopology topology,
    ILogger<RabbitMqMessagePublisher> logger) : IMessagePublisher, IAsyncDisposable
{
    private readonly SemaphoreSlim _lock = new(1, 1);
    private IChannel? _channel;
    private bool _topologyDeclared;

    public Task PublishAsync(OutboundMessage message, CancellationToken cancellationToken) =>
        PublishAsync(
            topology.MainExchange,
            RabbitMqTopology.RoutingKey(message.Channel),
            message.MessageId,
            message.Headers,
            message.Body,
            cancellationToken);

    public async Task PublishAsync(
        string exchange,
        string routingKey,
        string messageId,
        IReadOnlyDictionary<string, string> headers,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        var properties = RabbitMqHeaders.CreateProperties(messageId, headers);

        await _lock.WaitAsync(cancellationToken);
        try
        {
            var channel = await GetChannelAsync(cancellationToken);
            await channel.BasicPublishAsync(
                exchange,
                routingKey,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: cancellationToken);
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            logger.LogWarning(ex, "Publish to {Exchange}/{RoutingKey} failed", exchange, routingKey);
            await ResetChannelAsync();
            throw;
        }
        finally
        {
            _lock.Release();
        }
    }

    private async Task<IChannel> GetChannelAsync(CancellationToken cancellationToken)
    {
        if (_channel is { IsOpen: true })
        {
            return _channel;
        }

        await ResetChannelAsync();

        var connection = await connections.GetConnectionAsync(cancellationToken);
        var channel = await connection.CreateChannelAsync(
            new CreateChannelOptions(publisherConfirmationsEnabled: true, publisherConfirmationTrackingEnabled: true),
            cancellationToken);

        if (!_topologyDeclared)
        {
            await topology.DeclareAsync(channel, cancellationToken);
            _topologyDeclared = true;
        }

        _channel = channel;
        return channel;
    }

    private async Task ResetChannelAsync()
    {
        if (_channel is null)
        {
            return;
        }

        try
        {
            await _channel.DisposeAsync();
        }
        catch
        {
            // ignored: the channel is being replaced
        }

        _channel = null;
    }

    public async ValueTask DisposeAsync()
    {
        await ResetChannelAsync();
        _lock.Dispose();
    }
}

internal static class RabbitMqHeaders
{
    public static BasicProperties CreateProperties(string messageId, IReadOnlyDictionary<string, string> headers) => new()
    {
        MessageId = messageId,
        ContentType = "application/json",
        ContentEncoding = "utf-8",
        Persistent = true,
        Type = headers.GetValueOrDefault(MessageHeaders.MessageType),
        CorrelationId = headers.GetValueOrDefault(MessageHeaders.CorrelationId),
        Timestamp = new AmqpTimestamp(DateTimeOffset.UtcNow.ToUnixTimeSeconds()),
        Headers = headers.ToDictionary(h => h.Key, h => (object?)h.Value)
    };

    /// <summary>AMQP string headers arrive as byte[]; complex values (e.g. x-death tables) are skipped.</summary>
    public static Dictionary<string, string> Read(IReadOnlyBasicProperties properties)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

        if (properties.Headers is not null)
        {
            foreach (var (key, value) in properties.Headers)
            {
                var text = value switch
                {
                    null => null,
                    byte[] bytes => Encoding.UTF8.GetString(bytes),
                    string s => s,
                    IDictionary or IList => null,
                    _ => Convert.ToString(value, CultureInfo.InvariantCulture)
                };

                if (text is not null)
                {
                    result[key] = text;
                }
            }
        }

        if (!string.IsNullOrEmpty(properties.CorrelationId))
        {
            result.TryAdd(MessageHeaders.CorrelationId, properties.CorrelationId);
        }

        if (!string.IsNullOrEmpty(properties.MessageId))
        {
            result.TryAdd(MessageHeaders.MessageId, properties.MessageId);
        }

        return result;
    }
}
