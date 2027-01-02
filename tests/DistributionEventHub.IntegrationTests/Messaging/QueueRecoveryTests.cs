using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using System.Text.RegularExpressions;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Testcontainers.RabbitMq;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     The connection to the broker is lost while a handler runs for a long time: every queue of the process has its consumer
///     back while that handler still runs. Counted at the broker, because the health checks of the hub stay
///     healthy while a durable queue has no consumer.
/// </summary>
[Trait("Category", "Integration")]
public sealed class QueueRecoveryTests : IAsyncLifetime
{
    public record Item(string Id);

    /// <summary>
    ///     The client waits 5 s before it connects again, and the supervisor declares a lost exclusive queue again within
    ///     15 s. A wait for the drain timeout of 30 s is too long for this limit.
    /// </summary>
    private static readonly TimeSpan RecoveryLimit = TimeSpan.FromSeconds(30);

    /// <summary>After a second loss: another recovery, or a few rounds of the supervisor until it replaces the connection.</summary>
    private static readonly TimeSpan SecondLossLimit = TimeSpan.FromSeconds(60);

    private readonly RabbitMqContainer _broker = new RabbitMqBuilder("rabbitmq:3-management")
        .WithUsername("guest").WithPassword("guest").Build();

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync() => await _broker.StartAsync();

    public async ValueTask DisposeAsync() => await _broker.DisposeAsync();

    /// <param name="serial">The held queue handles one message at a time, as a cron trigger does by default.</param>
    /// <param name="stopped">The connection is lost while the hub stops the held endpoint, as in a redeploy.</param>
    [Theory]
    [InlineData(true, false)]
    [InlineData(false, false)]
    [InlineData(true, true)]
    [InlineData(false, true)]
    public async Task ConnectionLostDuringALongRun_EveryQueueHasItsConsumerBackBeforeTheRunEnds(bool serial, bool stopped)
    {
        var options = Options(serial);
        await using var provider = BuildProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await RegisterAsync("before", () => Task.CompletedTask);
            var held = await RegisterAsync("held", () =>
            {
                // Only the first run is held: the broker delivers its message again after the loss.
                return running.TrySetResult() ? release.Task : Task.CompletedTask;
            });
            await RegisterAsync("after-1", () => Task.CompletedTask);
            await RegisterAsync("after-2", () => Task.CompletedTask);
            await await provider.GetRequiredService<IDistributionEventHubService>()
                .SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await running.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);
            if (stopped)
            {
                _ = held.DisposeAsync().AsTask();
                await Task.Delay(1000, Token);
            }

            await LoseConnectionsAsync();

            // A stopped endpoint must not come back.
            var expected = $"after-1=1, after-2=1, before=1, held={(stopped ? 0 : 1)}";
            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected,
                "the other queues do not wait for the handler that still runs");

            release.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            (await ConsumersAsync()).Should().Be(expected, "the end of the long run changes nothing");
        }
        finally
        {
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        async Task<EndpointHandle> RegisterAsync(string queue, Func<Task> handler)
        {
            var handle = control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => handler(), options);
            await handle.WaitUntilReadyAsync(Token);
            return handle;
        }
    }

    /// <summary>
    ///     The connection is lost a second time while the client still recovers it from the first loss, which includes
    ///     Wolverine's rebuild of the listeners. That rebuild is held up until the client knows about the second loss, so the
    ///     second loss always falls into the recovery. The exclusive per-instance queue (broadcasts) is gone after each loss.
    /// </summary>
    [Fact]
    public async Task ConnectionLostAgainDuringItsRecovery_EveryQueueHasItsConsumerBackAndHandlesMessages()
    {
        const string expected = "after-1=1, before=1, exclusive=1, held=1";
        using var gate = new RebuildGate();
        var ledger = new RecoveryLedger();
        await using var provider = BuildProvider(gate, ledger);
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();
        string[] queues = ["before", "held", "after-1"];
        try
        {
            foreach (var queue in queues)
            {
                await control.RegisterRoutedEventConsumer<Item>(queue, (item, _) =>
                {
                    // Only the first run is held: the broker delivers its message again after the loss.
                    if (item.Id == "long" && running.TrySetResult())
                    {
                        return release.Task;
                    }

                    handled.Enqueue($"{queue} {item.Id}");
                    return Task.CompletedTask;
                }, Options(true)).WaitUntilReadyAsync(Token);
            }

            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected);
            await await hub.SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await running.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);

            gate.Close("before");
            await LoseConnectionsAsync();
            await gate.Reached.WaitAsync(RecoveryLimit, Token);
            await LoseConnectionsDuringTheRecoveryAsync();
            gate.Open();

            (await WaitForConsumersAsync(expected, SecondLossLimit)).Should().Be(expected, "the long run is still held");
            foreach (var queue in queues)
            {
                await await hub.SendAsync(new Uri("queue:" + queue), new Item("later"), Token);
            }

            await hub.PublishAsync(new RecoveryBroadcast { Id = "later" }, Token);
            await TestHelpers.WaitForCondition(() => queues.All(q => handled.Contains(q + " later")) &&
                ledger.Count("broadcast", "later") > 0, TimeSpan.FromSeconds(20));
            release.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            (await ConsumersAsync()).Should().Be(expected, "the end of the long run changes nothing");
            handled.Order(StringComparer.Ordinal).Should().Equal("after-1 later", "before later", "held later", "held long");
            ledger.Count("broadcast", "later").Should().Be(1, "the exclusive queue receives it once");
            provider.GetRequiredService<WolverineMessagingHost>().ConnectionReplacements.Should().Be(1);
            gate.HostReplacementWarnings.Should().Be(1);
        }
        finally
        {
            gate.Open();
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    ///     A consumer on a topic exchange has an exclusive auto-delete queue, which is gone with the connection together with
    ///     its exchange and its bindings. After a loss it has one consumer and both bindings again and receives each event once.
    /// </summary>
    [Fact]
    public async Task ConnectionLost_ATopicConsumerHasItsBindingsBackAndReceivesEachEventOnce()
    {
        await using var provider = BuildProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var handled = new ConcurrentQueue<string>();
        try
        {
            await control.RegisterRoutedEventConsumer<Item>("before", (_, _) => Task.CompletedTask, Options(true))
                .WaitUntilReadyAsync(Token);
            await control.RegisterRoutedEventConsumer<Item>("topic", "a.#", item =>
            {
                handled.Enqueue(item.Id);
                return Task.CompletedTask;
            }).WaitUntilReadyAsync(Token);
            var expected = await TopicTopologyAsync();
            expected.Should().StartWith("before=1, topic=1; ").And.Contain("(a.#)");

            await LoseConnectionsAsync();

            var clock = Stopwatch.StartNew();
            var topology = await TopicTopologyAsync();
            while (topology != expected && clock.Elapsed < RecoveryLimit)
            {
                await Task.Delay(500, Token);
                topology = await TopicTopologyAsync();
            }

            topology.Should().Be(expected);
            string[] events = ["event-1", "event-2", "event-3"];
            foreach (var id in events)
            {
                await hub.SendToExchangeAsync("topic", "a.b", new Item(id), Token);
            }

            await TestHelpers.WaitForCondition(() => handled.Count >= events.Length, TimeSpan.FromSeconds(20));
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            handled.Order(StringComparer.Ordinal).Should().Equal(events);
            (await TopicTopologyAsync()).Should().Be(expected, "it stays as it is");
        }
        finally
        {
            await control.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    ///     The rebuild of the listeners takes far longer than <see cref="LostConnectionWatch.Limit" /> on a connection that is
    ///     fine: no queue has a consumer meanwhile, and the supervisor still leaves the host alone.
    /// </summary>
    [Fact]
    public async Task RebuildAfterALossIsOnlySlow_TheHostIsNotReplaced()
    {
        const string expected = "after-1=1, before=1";
        using var gate = new RebuildGate();
        await using var provider = BuildProvider(gate);
        var control = provider.GetRequiredService<IEventHubControl>();
        var host = provider.GetRequiredService<WolverineMessagingHost>();
        await control.StartAsync(Token);
        try
        {
            foreach (var queue in (string[])["before", "after-1"])
            {
                await control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => Task.CompletedTask, Options(true))
                    .WaitUntilReadyAsync(Token);
            }

            gate.Close("before");
            await LoseConnectionsAsync();
            await gate.Reached.WaitAsync(RecoveryLimit, Token);
            var rounds = host.SupervisorRounds;
            await Task.Delay(LostConnectionWatch.Limit + TimeSpan.FromSeconds(15), Token);
            host.SupervisorRounds.Should().BeGreaterThan(rounds + LostConnectionWatch.Rounds, "the supervisor looked at it");
            (await ConsumersAsync()).Should().Be("after-1=0, before=0", "the rebuild is still held up");
            gate.Open();

            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected);
            host.ConnectionReplacements.Should().Be(0);
            gate.HostReplacementWarnings.Should().Be(0);
        }
        finally
        {
            gate.Open();
            await control.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    ///     A process with an exclusive per-instance queue (broadcasts) loses its connections while two of its queues are held
    ///     by long runs. Every queue has exactly one consumer again while both still run, and every message is
    ///     handled once, except those whose handler was held at the loss.
    /// </summary>
    /// <param name="heldAgain">The broker delivers the messages of the two runs again, and these runs are held as well.</param>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ConnectionLostDuringTwoLongRunsBesideAnExclusiveQueue_EveryQueueHasItsConsumerBackBeforeTheyEnd(
        bool heldAgain)
    {
        const string expected = "after-1=1, before=1, exclusive=1, held-2=1, held=1";
        using var log = new RecoveryLog();
        var ledger = new RecoveryLedger();
        await using var provider = BuildProvider(log, ledger);
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var running = new ConcurrentDictionary<string, byte>();
        string[] queues = ["before", "held", "held-2", "after-1"];
        try
        {
            foreach (var queue in queues)
            {
                await control.RegisterRoutedEventConsumer<Item>(queue, async (item, _) =>
                {
                    if (item.Id == "long" && (running.TryAdd(queue, 0) || heldAgain))
                    {
                        await release.Task;
                    }

                    ledger.Add(queue, item.Id);
                }, Options(true)).WaitUntilReadyAsync(Token);
            }

            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected);
            foreach (var queue in (string[])["held", "held-2"])
            {
                await await hub.SendAsync(new Uri("queue:" + queue), new Item("long"), Token);
            }

            await TestHelpers.WaitForCondition(() => running.Count == 2, TimeSpan.FromSeconds(20));

            await LoseConnectionsAsync();
            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected, "both runs are still held");

            foreach (var queue in queues)
            {
                await await hub.SendAsync(new Uri("queue:" + queue), new Item("later"), Token);
            }

            await hub.PublishAsync(new RecoveryBroadcast { Id = "later" }, Token);
            string[] free = heldAgain ? ["before", "after-1", "broadcast"] : [..queues, "broadcast"];
            await TestHelpers.WaitForCondition(() => free.All(q => ledger.Count(q, "later") > 0), TimeSpan.FromSeconds(20));
            (await ConsumersAsync()).Should().Be(expected, "the long runs are still held");

            release.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            (await ConsumersAsync()).Should().Be(expected, "the end of the long runs changes nothing");
            foreach (var queue in queues.Append("broadcast"))
            {
                ledger.Count(queue, "later").Should().Be(1, "{0} handles it once", queue);
            }

            ledger.Count("held", "long").Should().Be(2, "its handler was held at the loss");
            ledger.Count("held-2", "long").Should().Be(2, "its handler was held at the loss");
            provider.GetRequiredService<WolverineMessagingHost>().ConnectionReplacements.Should().Be(0,
                "the client recovered the connection itself");
        }
        finally
        {
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>When the queue "again" is stopped and registered again, counted from the loss.</summary>
    public enum Redeploy
    {
        /// <summary>The connection is lost while the hub waits for the broker to confirm the stop.</summary>
        StopsBeforeTheLoss,

        /// <summary>Before the client recovers the connection (5 s after the loss).</summary>
        RightAfterTheLoss,

        /// <summary>When the queue has its old consumer back; the run from before the loss still goes on.</summary>
        AfterTheRecovery
    }

    /// <summary>
    ///     Runs on two queues are held while the connection is lost, and one of the queues is stopped and registered again: the
    ///     stop ends, and the queue has one consumer, the new one. The old listener does not come back beside it.
    /// </summary>
    [Theory]
    [InlineData(Redeploy.StopsBeforeTheLoss, true)]
    [InlineData(Redeploy.StopsBeforeTheLoss, false)]
    [InlineData(Redeploy.RightAfterTheLoss, true)]
    [InlineData(Redeploy.AfterTheRecovery, true)]
    public async Task ConnectionLostAndQueueRegisteredAgainDuringItsRun_OnlyTheNewRegistrationConsumes(Redeploy redeploy,
        bool serial)
    {
        const string expected = "after-1=1, again=1, held=1";
        var options = Options(serial);
        await using var provider = BuildProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heldRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var againRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();
        try
        {
            await Register("held", _ => heldRuns.TrySetResult() ? release.Task : Task.CompletedTask)
                .WaitUntilReadyAsync(Token);
            var old = Register("again", item =>
            {
                handled.Enqueue("old " + item.Id);
                // Only the first run is held: the broker delivers its message again after the loss.
                return againRuns.TrySetResult() ? release.Task : Task.CompletedTask;
            });
            await old.WaitUntilReadyAsync(Token);
            await Register("after-1", _ => Task.CompletedTask).WaitUntilReadyAsync(Token);
            await await hub.SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await await hub.SendAsync(new Uri("queue:again"), new Item("long"), Token);
            await Task.WhenAll(heldRuns.Task, againRuns.Task).WaitAsync(TimeSpan.FromSeconds(20), Token);

            Task stop;
            if (redeploy == Redeploy.StopsBeforeTheLoss)
            {
                stop = old.DisposeAsync().AsTask();
                await Task.Delay(1000, Token);
                stop.IsCompleted.Should().BeFalse("the handler still runs");
                await LoseConnectionsAsync();
            }
            else
            {
                await LoseConnectionsAsync();
                if (redeploy == Redeploy.AfterTheRecovery)
                {
                    (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected, "the old consumer is back");
                }

                stop = old.DisposeAsync().AsTask();
            }

            var current = Register("again", item =>
            {
                handled.Enqueue("new " + item.Id);
                return Task.CompletedTask;
            });
            // The stop waits for the held run for 30 s, and the new registration waits for the stop.
            await stop.WaitAsync(TimeSpan.FromSeconds(40), Token);
            await current.WaitUntilReadyAsync(Token).WaitAsync(RecoveryLimit, Token);
            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected, "the two runs are still held");

            // More messages than one consumer, so that a second one would get some.
            handled.Clear();
            var sent = Enumerable.Range(1, 10).Select(i => i.ToString()).ToArray();
            foreach (var id in sent)
            {
                await await hub.SendAsync(new Uri("queue:again"), new Item(id), Token);
            }

            await TestHelpers.WaitForCondition(() => sent.All(id => handled.Contains("new " + id)), TimeSpan.FromSeconds(20));
            release.TrySetResult();
            // Longer than the recovery interval of the client (5 s): a listener that came back would consume now.
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            (await ConsumersAsync()).Should().Be(expected, "the end of the long runs changes nothing");
            handled.Should().OnlyContain(h => h.StartsWith("new "), "the old registration gets nothing any more");
            handled.Where(h => h != "new long").Should().BeEquivalentTo(sent.Select(id => "new " + id), "each is handled once");

            var clock = Stopwatch.StartNew();
            await control.StopAsync(Token);
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(10), "no stop is left waiting");
        }
        finally
        {
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        EndpointHandle Register(string queue, Func<Item, Task> handler) =>
            control.RegisterRoutedEventConsumer<Item>(queue, (item, _) => handler(item), options);
    }

    /// <summary>
    ///     A queue is stopped after the client recovered the connection and before Wolverine rebuilt its listener (the rebuild
    ///     of the listener before it is held up): the rebuild of the others does not wait for that stop, and the
    ///     stopped listener does not stay.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task QueueStoppedBeforeWolverineRebuildsIt_TheQueuesBehindItHaveTheirConsumerBack(bool registeredAgain)
    {
        var expected = $"after-1=1, after-2=1, again={(registeredAgain ? 1 : 0)}, held=1";
        using var gate = new RebuildGate();
        await using var provider = BuildProvider(gate);
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await Register("held", () => running.TrySetResult() ? release.Task : Task.CompletedTask).WaitUntilReadyAsync(Token);
            var old = Register("again", () => Task.CompletedTask);
            await old.WaitUntilReadyAsync(Token);
            await Register("after-1", () => Task.CompletedTask).WaitUntilReadyAsync(Token);
            await Register("after-2", () => Task.CompletedTask).WaitUntilReadyAsync(Token);
            await await provider.GetRequiredService<IDistributionEventHubService>()
                .SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await running.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);

            gate.Close("held");
            await LoseConnectionsAsync();
            await gate.Reached.WaitAsync(RecoveryLimit, Token);
            var clock = Stopwatch.StartNew();
            var stop = old.DisposeAsync().AsTask();
            var current = registeredAgain ? Register("again", () => Task.CompletedTask) : null;
            // Longer than the stop waits for a rebuild that is under way: it has asked the broker when the rebuild comes.
            await Task.Delay(TimeSpan.FromSeconds(1.5), Token);
            gate.Open();

            (await WaitForConsumersAsync(expected, RecoveryLimit)).Should().Be(expected, "the long run is still held");
            await stop.WaitAsync(TimeSpan.FromSeconds(10), Token);
            if (current != null)
            {
                await current.WaitUntilReadyAsync(Token).WaitAsync(TimeSpan.FromSeconds(10), Token);
            }

            TestContext.Current.TestOutputHelper?.WriteLine($"stopped after {clock.Elapsed.TotalSeconds:F1} s");
            release.TrySetResult();
            await Task.Delay(TimeSpan.FromSeconds(10), Token);
            (await ConsumersAsync()).Should().Be(expected, "the end of the long run changes nothing");
        }
        finally
        {
            gate.Open();
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        EndpointHandle Register(string queue, Func<Task> handler) =>
            control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => handler(), RoutedEventConsumerOptions.Default);
    }

    /// <summary>
    ///     A handler held since the loss ends, and Wolverine rebuilds the listeners of the other queues once more, because
    ///     the client tells their channels about the loss only then. They are redeployed under constant messages just when
    ///     their new channel is open and nothing consumes on it yet (the rebuild is held up there): only the new
    ///     registration consumes, and every message is handled once.
    /// </summary>
    /// <param name="heldFor">How long the rebuild is held up, in ms. No fixed time may decide that it does not come.</param>
    [Theory]
    [InlineData(300)]
    [InlineData(1050)]
    [InlineData(3000)]
    public async Task QueuesRedeployedWhileWolverineRebuildsThem_OnlyTheNewRegistrationsConsume(int heldFor)
    {
        const string expected = "after-1=1, after-2=1, again=1, held=1";
        var clock = Stopwatch.StartNew();
        var handled = new ConcurrentQueue<(string Queue, string Id, bool Old, TimeSpan At)>();
        var sent = new ConcurrentQueue<(string Queue, string Id)>();
        await RunWhileRebuiltAsync(async (control, hub, old, gate) =>
        {
            using var done = new CancellationTokenSource();
            var sending = Task.Run(async () =>
            {
                for (var i = 1; !done.IsCancellationRequested; i++)
                {
                    foreach (var queue in old.Keys)
                    {
                        var id = $"{queue} {i}";
                        await await hub.SendAsync(new Uri("queue:" + queue), new Item(id), Token);
                        sent.Enqueue((queue, id));
                    }

                    await Task.Delay(50, Token);
                }
            }, Token);

            var redeploy = Stopwatch.StartNew();
            var ready = old.ToDictionary(o => o.Key, o => RedeployAsync(o.Key, o.Value));
            await Task.Delay(heldFor, Token);
            gate.Open();
            await Task.WhenAll(ready.Values).WaitAsync(TimeSpan.FromSeconds(60), Token);
            redeploy.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "the stop does not wait for the closed channel");
            await Task.Delay(TimeSpan.FromSeconds(3), Token);
            for (var i = 0; i < 5; i++)
            {
                (await ConsumersAsync()).Should().Be(expected, "the old listeners do not come back");
                await Task.Delay(1000, Token);
            }

            await done.CancelAsync();
            await sending;
            await TestHelpers.WaitForCondition(() => sent.All(s => handled.Any(h => h.Id == s.Id)), TimeSpan.FromSeconds(20));
            await Task.Delay(2000, Token);
            handled.Select(h => h.Id).Should().BeEquivalentTo(sent.Select(s => s.Id), "each is handled once");
            foreach (var (queue, task) in ready)
            {
                var readyAt = await task;
                handled.Where(h => h.Queue == queue && h.Old && h.At > readyAt).Should().BeEmpty("{0} has a new handler", queue);
                handled.Should().Contain(h => h.Queue == queue && !h.Old);
            }

            async Task<TimeSpan> RedeployAsync(string queue, EndpointHandle handle)
            {
                var stop = handle.DisposeAsync().AsTask();
                await Register(control, queue, false).WaitUntilReadyAsync(Token);
                var at = clock.Elapsed;
                await stop;
                return at;
            }
        }, (control, queue) => Register(control, queue, true));

        EndpointHandle Register(IEventHubControl control, string queue, bool old) =>
            control.RegisterRoutedEventConsumer<Item>(queue, (item, _) =>
            {
                handled.Enqueue((queue, item.Id, old, clock.Elapsed));
                return Task.CompletedTask;
            }, RoutedEventConsumerOptions.Default);
    }

    /// <summary>The same moment, but the whole hub stops: no handler runs any more, so it does not wait for anything.</summary>
    [Theory]
    [InlineData(300)]
    [InlineData(1050)]
    [InlineData(3000)]
    public async Task HubStoppedWhileWolverineRebuildsItsListeners_StopsWithinSeconds(int heldFor)
    {
        await RunWhileRebuiltAsync(async (control, _, _, gate) =>
        {
            var clock = Stopwatch.StartNew();
            var stop = control.StopAsync(Token);
            await Task.Delay(heldFor, Token);
            gate.Open();
            await stop.WaitAsync(TimeSpan.FromSeconds(60), Token);
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "no handler runs");
            (await ConsumersAsync()).Should().NotContain("=1");
        }, (control, queue) => control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => Task.CompletedTask,
            RoutedEventConsumerOptions.Default));
    }

    /// <summary>
    ///     A handler held since the loss ends while the hub waits for a later run of another queue it is stopping. The
    ///     client tells the channel of that queue about the loss only then, and Wolverine does not rebuild a listener that was
    ///     asked to stop: it stays disconnected on an open connection. The stop ends with the run, it does not
    ///     wait for the listener to consume again.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HandlerHeldSinceTheLossEndsWhileAStopWaitsForALaterRun_TheStopEndsWithThatRun(bool wholeHub)
    {
        const string recovered = "after-1=1, again=1, held=1";
        await using var provider = BuildProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var heldRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var heldEnds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterEnds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await Register("held", () => heldRuns.TrySetResult() ? heldEnds.Task : Task.CompletedTask).WaitUntilReadyAsync(Token);
            // One message at a time: the broker's confirmation of the stop waits behind the run.
            var again = Register("again", () =>
            {
                laterRuns.TrySetResult();
                return laterEnds.Task;
            });
            await again.WaitUntilReadyAsync(Token);
            await Register("after-1", () => Task.CompletedTask).WaitUntilReadyAsync(Token);
            await await hub.SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await heldRuns.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);
            await LoseConnectionsAsync();
            (await WaitForConsumersAsync(recovered, RecoveryLimit)).Should().Be(recovered);
            await Task.Delay(1000, Token);
            await await hub.SendAsync(new Uri("queue:again"), new Item("later"), Token);
            await laterRuns.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);

            var stop = wholeHub ? control.StopAsync(Token) : again.DisposeAsync().AsTask();
            await Task.Delay(1000, Token);
            heldEnds.TrySetResult();
            await Task.Delay(1000, Token);
            stop.IsCompleted.Should().BeFalse("the later run is not done");
            var clock = Stopwatch.StartNew();
            laterEnds.TrySetResult();
            await stop.WaitAsync(TimeSpan.FromSeconds(60), Token);

            TestContext.Current.TestOutputHelper?.WriteLine($"MEASURED stop ended {clock.Elapsed.TotalSeconds:F2} s after the run");
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "no handler runs any more");
        }
        finally
        {
            heldEnds.TrySetResult();
            laterEnds.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        EndpointHandle Register(string queue, Func<Task> handler) =>
            control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => handler(), Options(true));
    }

    /// <summary>
    ///     The queue was deleted, so every rebuild of its listener fails while the connection is open: the stop does not
    ///     wait for one that succeeds.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task ListenerWhoseRebuildFails_StopsWithinSeconds(bool wholeHub)
    {
        await using var provider = BuildProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(Token);
        var again = control.RegisterRoutedEventConsumer<Item>("again", (_, _) => Task.CompletedTask, RoutedEventConsumerOptions.Default);
        await again.WaitUntilReadyAsync(Token);
        (await _broker.ExecAsync(["rabbitmqctl", "delete_queue", "recovery-again"], Token)).ExitCode.Should().Be(0);
        await Task.Delay(5000, Token);
        var clock = Stopwatch.StartNew();
        await (wholeHub ? control.StopAsync(Token) : again.DisposeAsync().AsTask()).WaitAsync(TimeSpan.FromSeconds(60), Token);
        TestContext.Current.TestOutputHelper?.WriteLine($"MEASURED failing rebuild: {clock.Elapsed.TotalSeconds:F2} s");
        clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "no handler runs");
        await control.StopAsync(CancellationToken.None);
    }

    /// <summary>
    ///     A queue is stopped while its handler runs and its listener is disconnected on an open connection for longer than
    ///     the stop waits for it: the channel stays open until the handler ends, and its message is acknowledged on
    ///     it, so that the next registration does not get it again.
    ///     <para>
    ///         How it gets there: every time a handler held since a loss ends, Wolverine takes the late report for a
    ///         failed channel. From the third time within 30 s on it waits 2 s before it rebuilds the listener, and
    ///         the running handler keeps its channel during that time.
    ///     </para>
    /// </summary>
    [Fact]
    public async Task QueueStoppedDuringItsRunWhileItsListenerWaitsForARebuild_KeepsTheChannelUntilTheRunEnds()
    {
        const string consumers = "again=1, held=1";
        var log = new EntryLog("did not consume again within");
        await using var provider = BuildProvider(log);
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var heldEnds = new ConcurrentQueue<TaskCompletionSource>();
        var laterRuns = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterEnds = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();
        try
        {
            await Register("held", async item =>
            {
                // The runs the broker delivers again after a loss are not held.
                if (item.Id == $"round {heldEnds.Count + 1}")
                {
                    var end = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    heldEnds.Enqueue(end);
                    await end.Task;
                }
            }).WaitUntilReadyAsync(Token);
            var old = Register("again", async item =>
            {
                handled.Enqueue("old " + item.Id);
                laterRuns.TrySetResult();
                await laterEnds.Task;
            });
            await old.WaitUntilReadyAsync(Token);

            for (var round = 1; round <= 3; round++)
            {
                await await hub.SendAsync(new Uri("queue:held"), new Item($"round {round}"), Token);
                await TestHelpers.WaitForCondition(() => heldEnds.Count == round, TimeSpan.FromSeconds(20));
                await LoseConnectionsAsync();
                (await WaitForConsumersAsync(consumers, RecoveryLimit)).Should().Be(consumers);
                if (round == 3)
                {
                    await await hub.SendAsync(new Uri("queue:again"), new Item("later"), Token);
                    await laterRuns.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);
                }

                heldEnds.Last().TrySetResult();
                await Task.Delay(round == 3 ? 300 : 2500, Token);
            }

            var stop = old.DisposeAsync().AsTask();
            var current = Register("again", item =>
            {
                handled.Enqueue("new " + item.Id);
                return Task.CompletedTask;
            });
            await Task.Delay(TimeSpan.FromSeconds(6), Token);
            TestContext.Current.TestOutputHelper?.WriteLine($"MEASURED limit reached {log.Count} times, handled {string.Join(", ", handled)}");
            stop.IsCompleted.Should().BeFalse("the handler still runs");
            handled.Should().Equal(["old later"], "its channel is open, so the broker does not deliver the message again");

            var clock = Stopwatch.StartNew();
            laterEnds.TrySetResult();
            await stop.WaitAsync(TimeSpan.FromSeconds(60), Token);
            await current.WaitUntilReadyAsync(Token).WaitAsync(RecoveryLimit, Token);
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "no handler runs any more");
            await Task.Delay(TimeSpan.FromSeconds(8), Token);
            handled.Should().Equal(["old later"], "the run was acknowledged on its channel");
            (await ConsumersAsync()).Should().Be(consumers);
            log.Count.Should().BePositive("the stop has to run into the limit, else this test proves nothing");
        }
        finally
        {
            foreach (var end in heldEnds)
            {
                end.TrySetResult();
            }

            laterEnds.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        EndpointHandle Register(string queue, Func<Item, Task> handler) =>
            control.RegisterRoutedEventConsumer<Item>(queue, (item, _) => handler(item), RoutedEventConsumerOptions.Default);
    }

    /// <summary>
    ///     The run of a queue goes on since the loss, and the queue is registered again while Wolverine rebuilds its listener
    ///     for longer than the stop waits for it. The rebuild ends while the run still goes on: the old listener does not
    ///     consume beside the new one until the run ends, and does not hand the messages of the queue round in circles.
    /// </summary>
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task QueueRegisteredAgainDuringItsRunAndASlowRebuild_TheOldListenerDoesNotComeBack(bool serial)
    {
        using var gate = new RebuildGate();
        await using var provider = BuildProvider(gate);
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<(string By, string Id, TimeSpan At)>();
        var clock = new Stopwatch();
        using var done = new CancellationTokenSource();
        try
        {
            var old = Register("old");
            await old.WaitUntilReadyAsync(Token);
            await await hub.SendAsync(new Uri("queue:again"), new Item("long"), Token);
            await running.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);
            gate.Close("again");
            await LoseConnectionsAsync();
            await gate.Reached.WaitAsync(RecoveryLimit, Token);

            await using var trace = await TraceAsync(clock);
            clock.Start();
            var began = Stopwatch.GetTimestamp();
            var sent = new ConcurrentQueue<(string Id, TimeSpan At)>();
            var sending = Task.Run(async () =>
            {
                for (var i = 1; !done.IsCancellationRequested; i++)
                {
                    await await hub.SendAsync(new Uri("queue:again"), new Item($"m{i}"), Token);
                    sent.Enqueue(($"m{i}", clock.Elapsed));
                    await Task.Delay(100, Token);
                }
            }, Token);
            var stop = old.DisposeAsync().AsTask();
            var current = Register("new");
            await Task.Delay(1500, Token);
            var opened = clock.Elapsed;
            stop.IsCompleted.Should().BeFalse("the run still goes on");
            gate.Open();

            // The stop waits for the run for 30 s, and the new registration for the stop.
            var ready = current.WaitUntilReadyAsync(Token);
            var looks = new List<(TimeSpan At, bool Ready, string Consumers)>();
            var readyAt = TimeSpan.MaxValue;
            var end = TimeSpan.MaxValue;
            while (clock.Elapsed < end && clock.Elapsed < TimeSpan.FromSeconds(90))
            {
                var wasReady = ready.IsCompleted;
                if (wasReady && end == TimeSpan.MaxValue)
                {
                    readyAt = clock.Elapsed;
                    end = readyAt + TimeSpan.FromSeconds(10);
                }

                looks.Add((clock.Elapsed, wasReady, await ConsumersAsync()));
                await Task.Delay(500, Token);
            }

            await done.CancelAsync();
            await sending;
            var released = clock.Elapsed;
            release.TrySetResult();
            await stop.WaitAsync(RecoveryLimit, Token);
            for (var i = 0; i < 200 && !sent.All(m => handled.Any(h => h.Id == m.Id)); i++)
            {
                await Task.Delay(100, Token);
            }

            // Time for a second copy.
            await Task.Delay(2000, Token);

            // The cancel of the consumer that came back may take a moment.
            var settled = opened + TimeSpan.FromSeconds(3);
            var byMessage = handled.Where(h => h.Id != "long").GroupBy(h => h.Id).ToDictionary(g => g.Key, g => g.Count());
            var waits = sent.Select(m => handled.Where(h => h.Id == m.Id).Select(h => h.At).DefaultIfEmpty(TimeSpan.MaxValue).Min() -
                                         (m.At > readyAt ? m.At : readyAt)).ToList();
            var longestWait = waits.Max();
            var publishes = trace.Seen.Count(s => s.Published);
            var deliveries = trace.Seen.Count(s => !s.Published);
            var lateCopies = trace.Seen.Where(s => s.Published && s.At > settled).GroupBy(s => s.Id).Sum(g => g.Count()) -
                             trace.Seen.Where(s => s.Published).GroupBy(s => s.Id).Count(g => g.Min(s => s.At) > settled);
            var entries = gate.Entries.Where(e => e.At >= began).Select(e => (At: Stopwatch.GetElapsedTime(began, e.At), e.Text)).ToList();
            var limitAt = entries.FirstOrDefault(e => e.Text.Contains("did not consume again within", StringComparison.Ordinal)).At;
            var report = $"serial={serial}: gate opened {opened.TotalSeconds:F1} s and run ended {released.TotalSeconds:F1} s after the stop began; " +
                         $"sent {sent.Count}, published {publishes}, delivered {deliveries}, copies after {settled.TotalSeconds:F1} s: {lateCopies}, " +
                         $"handled at most {longestWait.TotalSeconds:F1} s after the new one was ready ({readyAt.TotalSeconds:F1} s) or they were sent, {waits.Count(w => w > TimeSpan.FromSeconds(5))} later than 5 s, " +
                         $"handled by old {handled.Count(h => h.By == "old" && h.Id != "long")}, by new {handled.Count(h => h.By == "new" && h.Id != "long")}, " +
                         $"missing {sent.Count(m => !byMessage.ContainsKey(m.Id))}, twice {byMessage.Count(h => h.Value > 1)}, " +
                         $"run [{string.Join(",", handled.Where(h => h.Id == "long").Select(h => h.By))}]; " +
                         $"consumers {string.Join(" | ", looks.Select(l => $"{l.At.TotalSeconds:F1}s{(l.Ready ? " ready" : "")} {l.Consumers}"))}; " +
                         $"log {string.Join(" | ", entries.Take(20).Select(e => $"{e.At.TotalSeconds:F2}s {(e.Text.Length > 100 ? e.Text[..100] : e.Text)}"))}";
            TestContext.Current.TestOutputHelper?.WriteLine("MEASURED " + report);

            limitAt.Should().BePositive("the stop has to run into its limit: {0}", report).And.BeLessThan(opened, "the rebuild ends after it: {0}", report);
            ready.IsCompletedSuccessfully.Should().BeTrue(report);
            // Without the last look before: the new one can consume already, shortly before it is ready.
            looks.Where(l => l.At > settled && l.At < readyAt - TimeSpan.FromSeconds(3)).Should().OnlyContain(l => l.Consumers == "again=0", "the old one was stopped: {0}", report);
            looks.Where(l => l.Ready).Should().NotBeEmpty().And.OnlyContain(l => l.Consumers == "again=1", "only the new one consumes: {0}", report);
            lateCopies.Should().Be(0, "nobody hands messages back: {0}", report);
            handled.Where(h => h.Id != "long").Should().OnlyContain(h => h.By == "new", report);
            byMessage.Keys.Should().BeEquivalentTo(sent.Select(m => m.Id), report);
            longestWait.Should().BeLessThan(TimeSpan.FromSeconds(5), "the new one does not wait for the run: {0}", report);
            byMessage.Values.Should().OnlyContain(count => count == 1, report);
        }
        finally
        {
            await done.CancelAsync();
            gate.Open();
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }

        EndpointHandle Register(string by) => control.RegisterRoutedEventConsumer<Item>("again", (item, _) =>
        {
            handled.Enqueue((by, item.Id, clock.Elapsed));
            // Only the first run is held: the broker delivers its message again after the loss.
            return running.TrySetResult() ? release.Task : Task.CompletedTask;
        }, Options(serial));
    }

    /// <summary>The publishes and deliveries of the messages "m1", "m2", ... as the broker's firehose shows them.</summary>
    private sealed class Trace(IConnection connection) : IAsyncDisposable
    {
        public ConcurrentQueue<(TimeSpan At, bool Published, string Id)> Seen { get; } = new();

        public ValueTask DisposeAsync() => connection.DisposeAsync();
    }

    /// <summary>Start it after the loss, which would close its connection too.</summary>
    private async Task<Trace> TraceAsync(Stopwatch clock)
    {
        (await _broker.ExecAsync(["rabbitmqctl", "trace_on"], Token)).ExitCode.Should().Be(0);
        var connection = await new ConnectionFactory
        {
            HostName = _broker.Hostname, Port = _broker.GetMappedPublicPort(5672), UserName = "guest", Password = "guest"
        }.CreateConnectionAsync(Token);
        var trace = new Trace(connection);
        var channel = await connection.CreateChannelAsync(cancellationToken: Token);
        var queue = (await channel.QueueDeclareAsync(cancellationToken: Token)).QueueName;
        await channel.QueueBindAsync(queue, "amq.rabbitmq.trace", "#", cancellationToken: Token);
        var consumer = new AsyncEventingBasicConsumer(channel);
        consumer.ReceivedAsync += (_, e) =>
        {
            var id = Regex.Match(Encoding.UTF8.GetString(e.Body.Span), "\"id\"\\s*:\\s*\"(m\\d+)\"", RegexOptions.IgnoreCase);
            if (id.Success)
            {
                trace.Seen.Enqueue((clock.Elapsed, e.RoutingKey.StartsWith("publish", StringComparison.Ordinal), id.Groups[1].Value));
            }

            return Task.CompletedTask;
        };
        await channel.BasicConsumeAsync(queue, true, consumer, Token);
        return trace;
    }

    /// <summary>Counts the log entries of the hub that contain a text, at every level.</summary>
    private sealed class EntryLog(string text) : ILoggerProvider, ILogger
    {
        private int _count;

        public int Count => _count;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            if (formatter(state, exception).Contains(text, StringComparison.Ordinal))
            {
                Interlocked.Increment(ref _count);
            }
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Dispose()
        {
        }
    }

    /// <summary>
    ///     Loses the connection while the handler of "held" runs, waits until every queue has its consumer back, lets the
    ///     handler end and calls <paramref name="act" /> when Wolverine has opened a new channel for each of the other
    ///     queues. Their rebuild goes on when the gate opens.
    /// </summary>
    private async Task RunWhileRebuiltAsync(
        Func<IEventHubControl, IDistributionEventHubService, Dictionary<string, EndpointHandle>, RebuildGate, Task> act,
        Func<IEventHubControl, string, EndpointHandle> register)
    {
        string[] queues = ["after-1", "after-2", "again"];
        using var gate = new RebuildGate();
        await using var provider = BuildProvider(gate);
        var control = provider.GetRequiredService<IEventHubControl>();
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await control.StartAsync(Token);
        var running = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await control.RegisterRoutedEventConsumer<Item>("held",
                    (_, _) => running.TrySetResult() ? release.Task : Task.CompletedTask, RoutedEventConsumerOptions.Default)
                .WaitUntilReadyAsync(Token);
            var handles = new Dictionary<string, EndpointHandle>();
            foreach (var queue in queues)
            {
                handles[queue] = register(control, queue);
                await handles[queue].WaitUntilReadyAsync(Token);
            }

            await await hub.SendAsync(new Uri("queue:held"), new Item("long"), Token);
            await running.Task.WaitAsync(TimeSpan.FromSeconds(20), Token);
            await LoseConnectionsAsync();
            const string recovered = "after-1=1, after-2=1, again=1, held=1";
            (await WaitForConsumersAsync(recovered, RecoveryLimit)).Should().Be(recovered);
            await Task.Delay(1000, Token);

            gate.Close(queues);
            release.TrySetResult();
            await gate.Reached.WaitAsync(TimeSpan.FromSeconds(20), Token);
            await act(control, hub, handles, gate);
        }
        finally
        {
            gate.Open();
            release.TrySetResult();
            await control.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>
    ///     Holds up the rebuild of listeners in the log entry Wolverine writes when it has opened their new channel, before
    ///     they consume on it. Each queue is held up once.
    /// </summary>
    private sealed class RebuildGate : ILoggerProvider, ILogger
    {
        private readonly Lock _lock = new();
        private readonly ManualResetEventSlim _open = new(true);
        private readonly HashSet<string> _waitFor = [];
        private TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>The rebuild of every queue of the last <see cref="Close" /> is held up.</summary>
        public Task Reached => _reached.Task;

        public void Close(params string[] queues)
        {
            lock (_lock)
            {
                _reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _waitFor.UnionWith(queues.Select(q => "/recovery-" + q));
                _open.Reset();
            }
        }

        public void Open() => _open.Set();

        /// <summary>The entries about the listener of the queue "again", from every level; noted before they are held up.</summary>
        public ConcurrentQueue<(long At, string Text)> Entries { get; } = new();

        private int _hostReplacementWarnings;

        /// <summary>How often the supervisor reported that it replaces the event host.</summary>
        public int HostReplacementWarnings => Volatile.Read(ref _hostReplacementWarnings);

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var text = formatter(state, exception);
            if (text.Contains("recovery-again", StringComparison.Ordinal) && text.Contains("istener", StringComparison.Ordinal))
            {
                Entries.Enqueue((Stopwatch.GetTimestamp(), text));
            }

            if (logLevel == LogLevel.Warning && text.StartsWith("Replacing the event host", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref _hostReplacementWarnings);
            }

            if (!text.StartsWith("Opened a new channel for Wolverine endpoint", StringComparison.Ordinal))
            {
                return;
            }

            lock (_lock)
            {
                if (_waitFor.RemoveWhere(q => text.EndsWith(q, StringComparison.Ordinal)) == 0)
                {
                    return;
                }

                if (_waitFor.Count == 0)
                {
                    _reached.TrySetResult();
                }
            }

            _open.Wait(TimeSpan.FromSeconds(60));
        }

        public ILogger CreateLogger(string categoryName) => this;

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

        public bool IsEnabled(LogLevel logLevel) => true;

        /// <summary>Opens it, and keeps the event usable: a listener may still log while the hub ends.</summary>
        public void Dispose() => _open.Set();
    }

    private static RoutedEventConsumerOptions Options(bool serial) => serial
        ? new RoutedEventConsumerOptions { PrefetchCount = 1, ConcurrentMessageLimit = 1 }
        : RoutedEventConsumerOptions.Default;

    /// <param name="log">Gets every log entry.</param>
    /// <param name="broadcasts">With it the process has an exclusive per-instance queue, whose broadcasts are noted there.</param>
    private ServiceProvider BuildProvider(ILoggerProvider? log = null, RecoveryLedger? broadcasts = null)
    {
        var services = new ServiceCollection();
        if (broadcasts != null)
        {
            services.AddSingleton(broadcasts);
        }

        services.AddLogging(b =>
        {
            if (log != null)
            {
                b.SetMinimumLevel(LogLevel.Debug).AddProvider(log);
            }
        });
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = "recovery";
            o.BrokerHost = _broker.Hostname;
            o.BrokerPort = _broker.GetMappedPublicPort(5672);
            o.BrokerUser = "guest";
            o.BrokerPassword = "guest";
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "QueueRecoveryTestService";
            config.AutomaticallyStartBusDuringStartup = false;
            if (broadcasts != null)
            {
                config.AddBroadcastEventConsumer<RecoveryBroadcastConsumer, RecoveryBroadcast>();
            }
        });
        return services.BuildServiceProvider();
    }

    /// <summary>
    ///     Returns when the broker counts no consumer any more, so that those of the lost connection are not taken for recovered
    ///     ones. The client starts to recover 5 s after the loss.
    /// </summary>
    private async Task LoseConnectionsAsync()
    {
        (await _broker.ExecAsync(["rabbitmqctl", "close_all_connections", "connection lost test"], Token))
            .ExitCode.Should().Be(0);
        await TestHelpers.WaitForConditionAsync(async () => !(await ConsumersAsync()).Contains("=1"), TimeSpan.FromSeconds(20));
    }

    /// <summary>
    ///     Returns when the client knows that it lost the connections again. The broker drops a connection when the client has
    ///     confirmed the close; right after that confirmation the client tells its own recovery about the loss.
    /// </summary>
    private async Task LoseConnectionsDuringTheRecoveryAsync()
    {
        var clock = Stopwatch.StartNew();
        var lost = await ConnectionsAsync();
        lost.Should().NotBeEmpty("the client is connected again");
        (await _broker.ExecAsync(["rabbitmqctl", "close_all_connections", "connection lost again test"], Token))
            .ExitCode.Should().Be(0);
        await TestHelpers.WaitForConditionAsync(async () => !(await ConnectionsAsync()).Intersect(lost).Any(),
            TimeSpan.FromSeconds(20));
        await Task.Delay(1000, Token);
        TestContext.Current.TestOutputHelper?.WriteLine($"lost again within {clock.Elapsed.TotalSeconds:F1} s");
    }

    private async Task<string[]> ConnectionsAsync()
    {
        var listed = await _broker.ExecAsync(["rabbitmqctl", "list_connections", "pid", "--no-table-headers"], Token);
        return listed.Stdout.Split('\n', StringSplitOptions.TrimEntries).Where(l => l.StartsWith('<')).ToArray();
    }

    /// <summary>The consumers when they are as expected, else those at the end of the limit.</summary>
    private async Task<string> WaitForConsumersAsync(string expected, TimeSpan limit)
    {
        var clock = Stopwatch.StartNew();
        var consumers = await ConsumersAsync();
        while (consumers != expected && clock.Elapsed < limit)
        {
            await Task.Delay(500, Token);
            consumers = await ConsumersAsync();
        }

        TestContext.Current.TestOutputHelper?.WriteLine($"{consumers} after {clock.Elapsed.TotalSeconds:F0} s");
        return consumers;
    }

    /// <summary>The consumers of the two queues and the bindings of the topic queue as the broker lists them.</summary>
    private async Task<string> TopicTopologyAsync()
    {
        var queues = await _broker.ExecAsync(["rabbitmqctl", "list_queues", "name", "consumers", "--no-table-headers"], Token);
        var bindings = await _broker.ExecAsync(["rabbitmqctl", "list_bindings", "source_name", "destination_name",
            "routing_key", "--no-table-headers"], Token);
        var consumers = queues.Stdout.Split('\n').Select(l => l.Split('\t', StringSplitOptions.TrimEntries))
            .Where(f => f.Length == 2 && (f[0] == "recovery-before" || f[0].StartsWith("recovery-topic-", StringComparison.Ordinal)))
            .Select(f => $"{(f[0] == "recovery-before" ? "before" : "topic")}={f[1]}").Order(StringComparer.Ordinal);
        var bound = bindings.Stdout.Split('\n').Select(l => l.Split('\t', StringSplitOptions.TrimEntries))
            .Where(f => f.Length == 3 && f[0].Length > 0 && f[1].StartsWith("recovery-topic-", StringComparison.Ordinal))
            .Select(f => $"{f[0]} -> {f[1]} ({f[2]})").Order(StringComparer.Ordinal);
        return $"{string.Join(", ", consumers)}; {string.Join(", ", bound)}";
    }

    /// <summary>The consumers of the queues of this test as the broker counts them, the per-instance queue as "exclusive".</summary>
    private async Task<string> ConsumersAsync()
    {
        var listed = await _broker.ExecAsync(["rabbitmqctl", "list_queues", "name", "consumers", "--no-table-headers"], Token);
        return string.Join(", ", listed.Stdout.Split('\n').Select(l => l.Split('\t', StringSplitOptions.TrimEntries))
            .Where(f => f.Length == 2)
            .Select(f => f[0].StartsWith("recovery-octo::service::", StringComparison.Ordinal) ? ["recovery-exclusive", f[1]] : f)
            .Where(f => f[0] is "recovery-before" or "recovery-held" or "recovery-held-2" or "recovery-after-1" or
                "recovery-after-2" or "recovery-again" or "recovery-exclusive")
            .Select(f => $"{f[0]["recovery-".Length..]}={f[1]}").Order(StringComparer.Ordinal));
    }
}
