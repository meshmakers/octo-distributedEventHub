namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>How many messages of a queue the broker pushes to this process and are handled at once.</summary>
internal static class ConsumptionLimit
{
    /// <summary>
    ///     The default, as in MassTransit 8.5.12: <c>max(processor count × 2, 16)</c>
    ///     (<c>TransportConfiguration.DefaultTransportConfiguration</c>); without a limit of its own an endpoint handled as
    ///     many messages at once as it prefetched (<c>RabbitMqQueueReceiveEndpointContext</c>).
    /// </summary>
    internal static int GetDefault(int processorCount) => Math.Max(processorCount * 2, 16);

    /// <summary>The smaller one of both options, the one that is set, or the default.</summary>
    internal static ushort For(int? prefetchCount, int? concurrentMessageLimit, int processorCount)
    {
        var limit = prefetchCount is { } prefetch && concurrentMessageLimit is { } concurrency
            ? Math.Min(prefetch, concurrency)
            : prefetchCount ?? concurrentMessageLimit ?? GetDefault(processorCount);
        return (ushort)Math.Clamp(limit, 1, ushort.MaxValue);
    }
}
