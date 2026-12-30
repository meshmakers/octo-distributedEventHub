namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>How many messages of a queue the broker pushes to this process, and how many of them are handled at once.</summary>
internal readonly record struct ConsumptionLimits(ushort PrefetchCount, ushort Concurrency)
{
    /// <summary>
    ///     The default of both values, as in MassTransit 8.5.12: <c>max(processor count × 2, 16)</c>
    ///     (<c>TransportConfiguration.DefaultTransportConfiguration</c>); without a limit of its own an endpoint handled as
    ///     many messages at once as it prefetched (<c>RabbitMqQueueReceiveEndpointContext</c>).
    /// </summary>
    internal static int GetDefault(int processorCount) => Math.Max(processorCount * 2, 16);

    /// <summary>
    ///     A prefetch count that is not set is raised to a higher concurrency limit; one that is set bounds the
    ///     concurrency, because the broker pushes no more messages than that.
    /// </summary>
    internal static ConsumptionLimits For(int? prefetchCount, int? concurrentMessageLimit, int processorCount)
    {
        var prefetch = prefetchCount ?? Math.Max(GetDefault(processorCount), concurrentMessageLimit ?? 0);
        var concurrency = Math.Min(concurrentMessageLimit ?? prefetch, prefetch);
        return new ConsumptionLimits(ToUShort(prefetch), ToUShort(concurrency));
    }

    private static ushort ToUShort(int value) => (ushort)Math.Clamp(value, 1, ushort.MaxValue);
}
