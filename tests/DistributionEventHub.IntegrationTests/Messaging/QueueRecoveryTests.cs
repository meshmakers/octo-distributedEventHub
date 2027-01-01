using System.Collections.Concurrent;
using System.Diagnostics;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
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
    ///     Measured without a held handler: about 11 s (the client waits 5 s before each attempt, and the first one fails
    ///     while an exclusive queue is gone). A wait for the drain timeout of 30 s is too long for this limit.
    /// </summary>
    private static readonly TimeSpan RecoveryLimit = TimeSpan.FromSeconds(30);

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
    [Fact]
    public async Task QueuesRedeployedWhileWolverineRebuildsThem_OnlyTheNewRegistrationsConsume()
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
            await Task.Delay(300, Token);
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
    [Fact]
    public async Task HubStoppedWhileWolverineRebuildsItsListeners_StopsWithinSeconds()
    {
        await RunWhileRebuiltAsync(async (control, _, _, gate) =>
        {
            var clock = Stopwatch.StartNew();
            var stop = control.StopAsync(Token);
            await Task.Delay(300, Token);
            gate.Open();
            await stop.WaitAsync(TimeSpan.FromSeconds(60), Token);
            clock.Elapsed.Should().BeLessThan(TimeSpan.FromSeconds(5), "no handler runs");
            (await ConsumersAsync()).Should().NotContain("=1");
        }, (control, queue) => control.RegisterRoutedEventConsumer<Item>(queue, (_, _) => Task.CompletedTask,
            RoutedEventConsumerOptions.Default));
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

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            var text = formatter(state, exception);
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

        public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Information;

        /// <summary>Opens it, and keeps the event usable: a listener may still log while the hub ends.</summary>
        public void Dispose() => _open.Set();
    }

    private static RoutedEventConsumerOptions Options(bool serial) => serial
        ? new RoutedEventConsumerOptions { PrefetchCount = 1, ConcurrentMessageLimit = 1 }
        : RoutedEventConsumerOptions.Default;

    private ServiceProvider BuildProvider(ILoggerProvider? log = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            if (log != null)
            {
                b.AddProvider(log);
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

    /// <summary>The consumers of the queues of this test as the broker counts them.</summary>
    private async Task<string> ConsumersAsync()
    {
        var listed = await _broker.ExecAsync(["rabbitmqctl", "list_queues", "name", "consumers", "--no-table-headers"], Token);
        return string.Join(", ", listed.Stdout.Split('\n').Select(l => l.Split('\t', StringSplitOptions.TrimEntries))
            .Where(f => f.Length == 2 && f[0] is ("recovery-before" or "recovery-held" or "recovery-after-1" or "recovery-after-2" or
                "recovery-again"))
            .Select(f => $"{f[0]["recovery-".Length..]}={f[1]}").Order(StringComparer.Ordinal));
    }
}
