using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

/// <summary>Prefetch and concurrency of an event queue: the defaults are those of MassTransit 8.5.12.</summary>
public class ConsumptionLimitsTests
{
    [Theory]
    [InlineData(null, null, 4, 16, 16)] // at least 16
    [InlineData(null, null, 24, 48, 48)] // processor count x 2
    [InlineData(8, null, 24, 8, 8)] // the prefetch count alone is the limit too
    [InlineData(8, 4, 24, 8, 4)]
    [InlineData(1, 1, 24, 1, 1)] // LatestOnly
    [InlineData(null, 1, 24, 48, 1)] // serial, with the default prefetch
    [InlineData(null, 100, 4, 100, 100)] // a higher limit raises the default prefetch
    [InlineData(2, 10, 4, 2, 2)] // an explicit prefetch count bounds the concurrency
    [InlineData(100_000, null, 4, ushort.MaxValue, ushort.MaxValue)]
    public void For_AppliesTheOptionsOverTheDefaults(int? prefetch, int? limit, int processors, int expectedPrefetch,
        int expectedConcurrency)
    {
        var limits = ConsumptionLimits.For(prefetch, limit, processors);

        limits.PrefetchCount.Should().Be((ushort)expectedPrefetch);
        limits.Concurrency.Should().Be((ushort)expectedConcurrency);
    }
}
