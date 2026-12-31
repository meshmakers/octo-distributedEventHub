using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

/// <summary>How many messages of an event queue run at once: the default is that of MassTransit 8.5.12.</summary>
public class ConsumptionLimitTests
{
    [Theory]
    [InlineData(null, null, 4, 16)] // at least 16
    [InlineData(null, null, 24, 48)] // processor count x 2
    [InlineData(8, null, 24, 8)] // the prefetch count alone is the limit too
    [InlineData(8, 4, 24, 4)]
    [InlineData(1, 1, 24, 1)] // LatestOnly
    [InlineData(null, 1, 24, 1)] // serial: nothing is prefetched behind the message that is being handled
    [InlineData(null, 100, 4, 100)] // a limit above the default
    [InlineData(2, 10, 4, 2)] // an explicit prefetch count bounds the concurrency
    [InlineData(100_000, null, 4, ushort.MaxValue)]
    public void For_AppliesTheOptionsOverTheDefault(int? prefetch, int? limit, int processors, int expected)
    {
        ConsumptionLimit.For(prefetch, limit, processors).Should().Be((ushort)expected);
    }
}
