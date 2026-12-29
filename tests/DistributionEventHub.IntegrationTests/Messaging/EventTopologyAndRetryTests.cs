using System.Text.RegularExpressions;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     The event endpoints of this version declare what the MassTransit endpoints of the earlier versions declared, and
///     retry as they did (AB#11755 M1). The earlier side is a real MassTransit bus (<see cref="MassTransitReplica" />).
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class EventTopologyAndRetryTests(RabbitMqFixture rabbitMq)
{
    [Fact]
    public async Task Topology_IsIdenticalToMassTransits_ExchangesQueuesBindingsAndFlags()
    {
        var oldPrefix = $"topo-old-{Guid.NewGuid():N}";
        var newPrefix = $"topo-new-{Guid.NewGuid():N}";
        var ledger = new InteropLedger();
        await using var old = await MassTransitReplica.StartAsync(rabbitMq, oldPrefix, "Svc", ledger);
        await old.ConnectTopicConsumerAsync("interop-topic", "tenant.#", ledger);
        await using var current = await EventHubInstance.StartAsync(rabbitMq, newPrefix, "Svc", ledger);
        await using var topic = current.ConnectTopicConsumer("interop-topic", "tenant.#", ledger);
        await Task.Delay(2000, TestContext.Current.CancellationToken);

        // The dead-letter queues exist only after the first failure on MassTransit; make both sides fail once.
        var oldTopology = Normalize(await rabbitMq.DumpTopologyAsync(oldPrefix), oldPrefix);
        var newTopology = Normalize(await rabbitMq.DumpTopologyAsync(newPrefix), newPrefix);
        TestContext.Current.TestOutputHelper?.WriteLine("MassTransit:\n" + string.Join("\n", oldTopology));
        TestContext.Current.TestOutputHelper?.WriteLine("Wolverine:\n" + string.Join("\n", newTopology));

        oldTopology.Should().NotBeEmpty();
        newTopology.Should().Equal(oldTopology, "exchanges, queues, bindings and flags must be the same");
    }

    /// <summary>
    ///     A handler that fails three times succeeds on the fourth call, 1 s, 5 s and 15 s after the failures, as the
    ///     MassTransit message retry of the earlier versions did; one that fails always lands in the error queue.
    /// </summary>
    [Fact]
    public async Task Retry_GapsAreOneFiveFifteenSeconds_LikeMassTransit()
    {
        var oldScript = new FailureScript(3);
        var newScript = new FailureScript(3);
        var ledger = new InteropLedger();
        var oldPrefix = $"retry-old-{Guid.NewGuid():N}";
        var newPrefix = $"retry-new-{Guid.NewGuid():N}";
        await using var old = await MassTransitReplica.StartAsync(rabbitMq, oldPrefix, "Svc", ledger, oldScript);
        await using var current = await EventHubInstance.StartAsync(rabbitMq, newPrefix, "Svc", ledger, newScript);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        var id = Guid.NewGuid().ToString("N");
        await old.SendToQueueAsync("interop-failing", new InteropFailing { Id = id });
        await await current.Service.SendAsync(new Uri("queue:interop-failing"), new InteropFailing { Id = id },
            TestContext.Current.CancellationToken);

        await TestHelpers.WaitForCondition(() => oldScript.Calls.Count >= 4 && newScript.Calls.Count >= 4,
            TimeSpan.FromSeconds(60));
        await TestHelpers.WaitForCondition(() => ledger.Items.Count(i => i.Id == id) == 2, TimeSpan.FromSeconds(10));

        var oldGaps = Gaps(oldScript);
        var newGaps = Gaps(newScript);
        TestContext.Current.TestOutputHelper?.WriteLine("MassTransit gaps: " + string.Join(", ", oldGaps));
        TestContext.Current.TestOutputHelper?.WriteLine("Wolverine gaps: " + string.Join(", ", newGaps));
        newScript.Calls.Should().HaveCount(4);
        foreach (var (gaps, expected) in new[] { (newGaps, new[] { 1.0, 5.0, 15.0 }), (oldGaps, new[] { 1.0, 5.0, 15.0 }) })
        {
            gaps.Should().HaveCount(3);
            for (var i = 0; i < 3; i++)
            {
                gaps[i].Should().BeInRange(expected[i] - 0.3, expected[i] + 1.5, "gap " + (i + 1));
            }
        }
    }

    [Fact]
    public async Task Retry_ExhaustedMessage_MovesToTheErrorQueueLikeMassTransit()
    {
        var oldScript = new FailureScript(int.MaxValue);
        var newScript = new FailureScript(int.MaxValue);
        var ledger = new InteropLedger();
        var oldPrefix = $"error-old-{Guid.NewGuid():N}";
        var newPrefix = $"error-new-{Guid.NewGuid():N}";
        await using var old = await MassTransitReplica.StartAsync(rabbitMq, oldPrefix, "Svc", ledger, oldScript);
        await using var current = await EventHubInstance.StartAsync(rabbitMq, newPrefix, "Svc", ledger, newScript);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        await old.SendToQueueAsync("interop-failing", new InteropFailing { Id = "x" });
        await await current.Service.SendAsync(new Uri("queue:interop-failing"), new InteropFailing { Id = "x" },
            TestContext.Current.CancellationToken);

        await TestHelpers.WaitForCondition(() => oldScript.Calls.Count >= 4 && newScript.Calls.Count >= 4,
            TimeSpan.FromSeconds(60));
        await Task.Delay(2000, TestContext.Current.CancellationToken);

        oldScript.Calls.Should().HaveCount(4, "one call and three retries, then the message is faulted");
        newScript.Calls.Should().HaveCount(4);
        var oldQueues = (await rabbitMq.DumpTopologyAsync(oldPrefix + "-interop-failing_error"))
            .Where(l => l.StartsWith("queue ")).ToList();
        var newQueues = (await rabbitMq.DumpTopologyAsync(newPrefix + "-interop-failing_error"))
            .Where(l => l.StartsWith("queue ")).ToList();
        Normalize(newQueues, newPrefix).Should().Equal(Normalize(oldQueues, oldPrefix));
        newQueues.Should().ContainSingle();
    }

    private static List<double> Gaps(FailureScript script) =>
        script.Calls.Zip(script.Calls.Skip(1), (a, b) => (b - a).TotalSeconds).ToList();

    private static List<string> Normalize(IEnumerable<string> lines, string prefix) => lines
        .Select(l => l.Replace(prefix, "PREFIX"))
        .Select(l => Regex.Replace(l, "[0-9a-f]{32}", "GUID"))
        .Select(l => Regex.Replace(l, "[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", "GUID"))
        .Order(StringComparer.Ordinal)
        .ToList();
}
