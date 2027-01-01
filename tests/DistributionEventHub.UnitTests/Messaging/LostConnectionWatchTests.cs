using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.UnitTests.Messaging;

/// <summary>When the supervisor replaces the event host because its listening connection stays dead.</summary>
public class LostConnectionWatchTests
{
    private readonly LostConnectionWatch _watch = new();

    [Theory]
    [InlineData(5, 15)]
    [InlineData(10, 20)]
    [InlineData(0.1, 15)]
    [InlineData(60, 120)]
    public void ConnectionStaysDead_ReplacedAfterTheLimitAndAtLeastThreeRounds(double pause, double expected)
    {
        FirstReplacement(from: 0, until: 300, pause).Should().BeApproximately(expected, 0.11);
    }

    [Theory]
    [InlineData(6)]
    [InlineData(12)]
    public void ConnectionRecoveredByTheClient_NotReplaced_HoweverOftenItIsLost(double recovery)
    {
        for (var second = 0; second < 600; second += 5)
        {
            _watch.Observe(second % 60 < recovery, TimeSpan.FromSeconds(second)).Should().BeFalse();
        }
    }

    [Fact]
    public void BrokerNotReachedInBetween_TheRoundsCountFromTheStart()
    {
        FirstReplacement(from: 0, until: 11, pause: 5).Should().BeNull();
        _watch.Reset();

        FirstReplacement(from: 15, until: 100, pause: 5).Should().Be(30);
    }

    [Fact]
    public void ConnectionDiesAgainAfterEveryReplacement_ThePausesGrowToTheirMaximum()
    {
        var replacements = Enumerable.Range(0, 300).Select(round => round * 5)
            .Where(second => _watch.Observe(true, TimeSpan.FromSeconds(second))).ToList();

        replacements.Zip(replacements.Skip(1), (a, b) => b - a).Should().Equal(60, 120, 240, 300, 300, 300);
    }

    [Fact]
    public void LossLongAfterTheLastReplacement_ReplacedAtOnceAndThePausesStartOver()
    {
        FirstReplacement(from: 0, until: 100, pause: 5).Should().Be(15);
        FirstReplacement(from: 20, until: 200, pause: 5).Should().Be(75);

        FirstReplacement(from: 1000, until: 1100, pause: 5).Should().Be(1015);
        FirstReplacement(from: 1020, until: 1200, pause: 5).Should().Be(1075);
    }

    /// <summary>The second of the first replacement while the connection is dead in every round, or null.</summary>
    private double? FirstReplacement(double from, double until, double pause)
    {
        for (var round = 0; from + round * pause <= until; round++)
        {
            var second = from + round * pause;
            if (_watch.Observe(true, TimeSpan.FromSeconds(second)))
            {
                return second;
            }
        }

        return null;
    }
}
