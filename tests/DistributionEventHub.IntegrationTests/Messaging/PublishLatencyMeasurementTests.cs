using System.Diagnostics;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Per-publish latency (AB#11755 M1): the time <c>PublishAsync</c> takes to return, for 1,000 broadcast events, on one
///     broker, MassTransit 8.5.12 replica of the earlier versions against the event hub of this version. A measurement,
///     not a gate: it runs only when asked for (category Performance) and writes its numbers next to the test assembly.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Performance")]
public class PublishLatencyMeasurementTests(RabbitMqFixture rabbitMq)
{
    private const int Warmup = 100;
    private const int Samples = 1000;
    private const int Rounds = 3;

    [Fact]
    public async Task PublishLatency_MassTransitReplicaAgainstWolverineHost()
    {
        var prefix = $"latency-{Guid.NewGuid():N}";
        var ledger = new InteropLedger();
        var token = TestContext.Current.CancellationToken;
        await using var mt = await MassTransitReplica.StartAsync(rabbitMq, prefix, "MtProducer", ledger);
        await using var deh = await EventHubInstance.StartAsync(rabbitMq, prefix, "DehProducer", ledger);
        await Task.Delay(1000, token);

        var lines = new List<string>();
        for (var round = 1; round <= Rounds; round++)
        {
            var old = await MeasureAsync(() => mt.PublishAsync(new InteropBroadcast { Id = "m" }));
            var now = await MeasureAsync(() => deh.Service.PublishAsync(new InteropBroadcast { Id = "w" }, token));
            lines.Add($"round {round}: masstransit {Format(old)} | wolverine {Format(now)}");
        }

        var path = Path.Combine(AppContext.BaseDirectory, "publish-latency.txt");
        await File.WriteAllLinesAsync(path, lines, token);
        lines.Should().HaveCount(Rounds, string.Join(Environment.NewLine, lines));
    }

    private static async Task<double[]> MeasureAsync(Func<Task> publish)
    {
        for (var i = 0; i < Warmup; i++)
        {
            await publish();
        }

        var samples = new double[Samples];
        for (var i = 0; i < Samples; i++)
        {
            var start = Stopwatch.GetTimestamp();
            await publish();
            samples[i] = Stopwatch.GetElapsedTime(start).TotalMilliseconds;
        }

        Array.Sort(samples);
        return samples;
    }

    private static string Format(double[] sorted) =>
        $"p50 {sorted[sorted.Length / 2]:F2} ms, p95 {sorted[(int)(sorted.Length * 0.95)]:F2} ms, " +
        $"p99 {sorted[(int)(sorted.Length * 0.99)]:F2} ms, max {sorted[^1]:F2} ms";
}
