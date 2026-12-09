using Microsoft.Extensions.Logging;
using Polly;
using Polly.CircuitBreaker;

namespace NotificationHub.Core.Delivery;

/// <summary>A concrete provider (SMTP, SendGrid, Twilio, Netgsm, ...). Returns the provider's message id.</summary>
public interface IDeliveryProvider<in TMessage>
{
    string Name { get; }

    Task<string?> SendAsync(TMessage message, CancellationToken cancellationToken);
}

public sealed class ProviderChainOptions
{
    /// <summary>Ordered provider names. The first is primary; the rest are fail-over targets.</summary>
    public List<string> Providers { get; set; } = [];

    /// <summary>Hard timeout per provider call.</summary>
    public TimeSpan AttemptTimeout { get; set; } = TimeSpan.FromSeconds(30);

    public double CircuitBreakerFailureRatio { get; set; } = 0.5;
    public int CircuitBreakerMinimumThroughput { get; set; } = 10;
    public TimeSpan CircuitBreakerSamplingDuration { get; set; } = TimeSpan.FromSeconds(60);
    public TimeSpan CircuitBreakerBreakDuration { get; set; } = TimeSpan.FromSeconds(30);
}

/// <summary>
/// Ordered provider fail-over with a circuit breaker + timeout per provider.
/// <list type="bullet">
/// <item>Permanent errors (invalid recipient, rejected content) are rethrown immediately — another provider would fail too.</item>
/// <item>Transient errors / timeouts / open circuits fall through to the next provider.</item>
/// <item>If every provider fails, a transient <see cref="DeliveryException"/> is thrown so the message is retried later.</item>
/// </list>
/// </summary>
public sealed class ProviderChain<TMessage>
{
    private readonly IReadOnlyList<(IDeliveryProvider<TMessage> Provider, ResiliencePipeline Pipeline)> _chain;
    private readonly ILogger _logger;

    public ProviderChain(IEnumerable<IDeliveryProvider<TMessage>> providers, ProviderChainOptions options, ILogger logger)
    {
        _logger = logger;
        var registered = providers.ToDictionary(p => p.Name, StringComparer.OrdinalIgnoreCase);
        if (registered.Count == 0)
        {
            throw new InvalidOperationException($"No delivery providers are registered for {typeof(TMessage).Name}.");
        }

        IReadOnlyList<string> order = options.Providers.Count > 0
            ? options.Providers
            : new List<string> { registered.Keys.First() };

        var chain = new List<(IDeliveryProvider<TMessage> Provider, ResiliencePipeline Pipeline)>(order.Count);
        foreach (var name in order)
        {
            if (!registered.TryGetValue(name, out var provider))
            {
                throw new InvalidOperationException(
                    $"Provider '{name}' is configured but not registered. Registered: {string.Join(", ", registered.Keys)}.");
            }

            chain.Add((provider, BuildPipeline(provider.Name, options)));
        }

        _chain = chain;
    }

    public IReadOnlyList<string> ProviderNames => _chain.Select(c => c.Provider.Name).ToArray();

    public async Task<DeliveryReceipt> SendAsync(TMessage message, CancellationToken cancellationToken)
    {
        var failures = new List<string>(_chain.Count);

        foreach (var (provider, pipeline) in _chain)
        {
            try
            {
                var providerMessageId = await pipeline.ExecuteAsync(
                    async token => await provider.SendAsync(message, token),
                    cancellationToken);

                if (failures.Count > 0)
                {
                    _logger.LogInformation(
                        "Delivered via fail-over provider {Provider} after: {Failures}",
                        provider.Name, string.Join(" | ", failures));
                }

                return new DeliveryReceipt(provider.Name, providerMessageId);
            }
            catch (DeliveryException ex) when (!ex.IsTransient)
            {
                throw;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (BrokenCircuitException)
            {
                failures.Add($"{provider.Name}: circuit open");
                _logger.LogWarning("Provider {Provider} skipped: circuit is open", provider.Name);
            }
            catch (Exception ex)
            {
                failures.Add($"{provider.Name}: {ex.Message}");
                _logger.LogWarning(ex, "Provider {Provider} failed transiently", provider.Name);
            }
        }

        throw DeliveryException.Transient(
            _chain[^1].Provider.Name,
            "All providers failed: " + string.Join(" | ", failures),
            "all_providers_failed");
    }

    private ResiliencePipeline BuildPipeline(string providerName, ProviderChainOptions options) =>
        new ResiliencePipelineBuilder { Name = $"provider:{providerName}" }
            .AddCircuitBreaker(new CircuitBreakerStrategyOptions
            {
                Name = $"circuit:{providerName}",
                FailureRatio = options.CircuitBreakerFailureRatio,
                MinimumThroughput = options.CircuitBreakerMinimumThroughput,
                SamplingDuration = options.CircuitBreakerSamplingDuration,
                BreakDuration = options.CircuitBreakerBreakDuration,
                // Permanent (recipient-level) errors say nothing about provider health.
                ShouldHandle = new PredicateBuilder().Handle<Exception>(ex =>
                    ex is not OperationCanceledException && ex is not DeliveryException { IsTransient: false }),
                OnOpened = args =>
                {
                    _logger.LogError(
                        "Circuit for provider {Provider} OPENED for {BreakDuration}", providerName, args.BreakDuration);
                    return default;
                },
                OnClosed = _ =>
                {
                    _logger.LogInformation("Circuit for provider {Provider} closed", providerName);
                    return default;
                }
            })
            .AddTimeout(options.AttemptTimeout)
            .Build();
}
