using System.Collections.Concurrent;
using System.Diagnostics;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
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

    private static RoutedEventConsumerOptions Options(bool serial) => serial
        ? new RoutedEventConsumerOptions { PrefetchCount = 1, ConcurrentMessageLimit = 1 }
        : RoutedEventConsumerOptions.Default;

    private ServiceProvider BuildProvider()
    {
        var services = new ServiceCollection();
        services.AddLogging();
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
