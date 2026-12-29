using System.Diagnostics;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Old and new instances on one broker (AB#11755 M1): a real MassTransit bus configured as the earlier versions were
///     (<see cref="MassTransitReplica" />) and an event hub of this version, each direction, for every kind of event
///     endpoint. The consumer lives in one process only, as in a rolling update where one service is already new.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class EventInteropTests(RabbitMqFixture rabbitMq)
{
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(20);

    private static async Task WaitForEventsAsync(InteropLedger ledger, string id, int count)
    {
        try
        {
            await TestHelpers.WaitForCondition(() => ledger.Items.Count(i => i.Id == id) >= count, Patience);
        }
        catch (TimeoutException)
        {
            throw new TimeoutException("Received only: " + string.Join(", ",
                ledger.Items.Where(i => i.Id == id).Select(i => i.Process + ":" + i.Type)));
        }
    }

    private static string NewPrefix() => $"interop-{Guid.NewGuid():N}";

    [Fact]
    public async Task MassTransitPublishes_EventHubConsumes_EveryKindOfEvent()
    {
        var prefix = NewPrefix();
        var ledger = new InteropLedger();
        await using var consumer = await EventHubInstance.StartAsync(rabbitMq, prefix, "Consumer", ledger);
        await using var topic = consumer.ConnectTopicConsumer("interop-topic", "tenant.#", ledger);
        await using var producer = await MassTransitReplica.StartAsync(rabbitMq, prefix, "Producer", ledger,
            consume: false);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        var id = Guid.NewGuid().ToString("N");
        await producer.PublishAsync(new InteropBroadcast { Id = id });
        await producer.SendToQueueAsync("interop-explicit", new InteropExplicit { Id = id });
        await producer.SendToQueueAsync(
            string.Format(CacheCommon.ServiceEndpointPattern, typeof(InteropRouted).FullName),
            new InteropRouted { Id = id });
        await producer.SendToExchangeAsync("interop-topic", "tenant.created", new InteropTopic { Id = id });

        await WaitForEventsAsync(ledger, id, 4);
        ledger.Items.Where(i => i.Id == id).Select(i => (i.Process, i.Type)).Should().BeEquivalentTo(
        [
            ("deh", nameof(InteropBroadcast)), ("deh", nameof(InteropExplicit)), ("deh", nameof(InteropRouted)),
            ("deh", nameof(InteropTopic))
        ], "every event arrives once, in the event hub of this version");
    }

    [Fact]
    public async Task EventHubPublishes_MassTransitConsumes_EveryKindOfEvent()
    {
        var prefix = NewPrefix();
        var ledger = new InteropLedger();
        await using var consumer = await MassTransitReplica.StartAsync(rabbitMq, prefix, "Consumer", ledger);
        await consumer.ConnectTopicConsumerAsync("interop-topic", "tenant.#", ledger);
        await using var producer = await EventHubInstance.StartAsync(rabbitMq, prefix, "Producer", ledger,
            consume: false);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        var id = Guid.NewGuid().ToString("N");
        var token = TestContext.Current.CancellationToken;
        await producer.Service.PublishAsync(new InteropBroadcast { Id = id }, token);
        await await producer.Service.SendAsync(new Uri("queue:interop-explicit"), new InteropExplicit { Id = id }, token);
        await await producer.Service.SendAsync(
            new Uri("queue:" + string.Format(CacheCommon.ServiceEndpointPattern, typeof(InteropRouted).FullName)),
            new InteropRouted { Id = id }, token);
        await producer.Service.SendToExchangeAsync("interop-topic", "tenant.created", new InteropTopic { Id = id }, token);

        await WaitForEventsAsync(ledger, id, 4);
        ledger.Items.Where(i => i.Id == id).Select(i => (i.Process, i.Type)).Should().BeEquivalentTo(
        [
            ("mt", nameof(InteropBroadcast)), ("mt", nameof(InteropExplicit)), ("mt", nameof(InteropRouted)),
            ("mt", nameof(InteropTopic))
        ], "every event arrives once, in the MassTransit instance");
    }

    [Fact]
    public async Task Broadcast_ReachesOldAndNewInstancesOnce()
    {
        var prefix = NewPrefix();
        var ledger = new InteropLedger();
        await using var old = await MassTransitReplica.StartAsync(rabbitMq, prefix, "Old", ledger);
        await using var current = await EventHubInstance.StartAsync(rabbitMq, prefix, "New", ledger);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        var id = Guid.NewGuid().ToString("N");
        await current.Service.PublishAsync(new InteropBroadcast { Id = id }, TestContext.Current.CancellationToken);
        await old.PublishAsync(new InteropBroadcast { Id = id + "-old" });

        await TestHelpers.WaitForCondition(() => ledger.Items.Count(i => i.Id.StartsWith(id)) >= 4, Patience);
        await Task.Delay(1500, TestContext.Current.CancellationToken);
        foreach (var message in new[] { id, id + "-old" })
        {
            ledger.Count("mt", nameof(InteropBroadcast), message).Should().Be(1, "published by " + message);
            ledger.Count("deh", nameof(InteropBroadcast), message).Should().Be(1, "published by " + message);
        }
    }

    /// <summary>One trace id from the producer to the consumer, whichever side is old and which new (AB#11755).</summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task TraceId_SurvivesTheHopBetweenOldAndNew(bool oldProduces)
    {
        using var source = new ActivitySource("interop-test");
        using var listener = new ActivityListener
        {
            ShouldListenTo = _ => true,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded
        };
        ActivitySource.AddActivityListener(listener);

        var prefix = NewPrefix();
        var ledger = new InteropLedger();
        await using var oldInstance = await MassTransitReplica.StartAsync(rabbitMq, prefix, "Old", ledger,
            consume: !oldProduces);
        await using var newInstance = await EventHubInstance.StartAsync(rabbitMq, prefix, "New", ledger,
            consume: oldProduces);
        await Task.Delay(1000, TestContext.Current.CancellationToken);

        var id = Guid.NewGuid().ToString("N");
        string traceId;
        using (var activity = source.StartActivity("producer"))
        {
            activity.Should().NotBeNull();
            traceId = activity!.TraceId.ToString();
            if (oldProduces)
            {
                await oldInstance.SendToQueueAsync("interop-explicit", new InteropExplicit { Id = id });
            }
            else
            {
                await await newInstance.Service.SendAsync(new Uri("queue:interop-explicit"),
                    new InteropExplicit { Id = id }, TestContext.Current.CancellationToken);
            }
        }

        await TestHelpers.WaitForCondition(() => ledger.Items.Any(i => i.Id == id), Patience);
        var received = ledger.Items.Single(i => i.Id == id);
        received.TraceId.Should().Be(traceId, "the consumer ran in the trace of the producer ({0} to {1})",
            oldProduces ? "old" : "new", oldProduces ? "new" : "old");
    }
}
