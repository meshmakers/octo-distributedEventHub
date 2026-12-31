using System.Collections.Concurrent;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     A receive endpoint whose start fails (the connection is just lost, or the broker refuses the consumer) and is tried
///     again must leave no consumer behind: whatever happens before, the queue has one consumer of this process, and only
///     the handler registered last gets messages. The consumers are counted at the broker.
/// </summary>
[Trait("Category", "Integration")]
[Trait("Category", "FailedStart")]
public class FailedStartTests : IAsyncLifetime
{
    public record Tick(int Sequence);

    private const string Queue = "failed-start";
    private const string OtherQueue = "failed-start-other";
    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(90);

    /// <summary>Longer than the recovery of a lost connection by the client (5 s) and two rounds of the supervisor.</summary>
    private static readonly TimeSpan Recovery = TimeSpan.FromSeconds(12);

    private readonly string _prefix = $"failed-start-{Guid.NewGuid():N}";
    private readonly ConcurrentQueue<string> _received = new();
    private readonly List<ServiceProvider> _processes = [];
    private ThrowawayRabbitMq _broker = null!;
    private ServiceProvider _peer = null!;
    private int _sequence;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    public async ValueTask InitializeAsync()
    {
        _broker = await ThrowawayRabbitMq.StartAsync();
        _peer = await StartAsync("Peer", "guest", "guest");
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var process in _processes)
        {
            await process.GetRequiredService<IEventHubControl>().StopAsync(CancellationToken.None);
            await process.DisposeAsync();
        }

        await _broker.DisposeAsync();
    }

    /// <summary>
    ///     The queue is redeployed at several points of time after the connection was lost while the broker runs. The
    ///     connection is lost once more afterwards: a listener that is still known to its connection would come back then.
    /// </summary>
    [Theory]
    [InlineData(0, Explicit = true)]
    [InlineData(2000)]
    [InlineData(4500, Explicit = true)]
    public async Task RedeployWhileTheConnectionIsLost_LeavesOneConsumer(int delayMilliseconds)
    {
        var victim = await StartVictimAsync();
        var first = await RegisterAsync(victim, "first");
        await SendAndExpectAsync("first", 1);

        await _broker.CloseVictimConnectionsAsync();
        await Task.Delay(delayMilliseconds, Token);
        await first.DisposeAsync();
        var second = await RegisterAsync(victim, "second");
        await Task.Delay(Recovery, Token);
        var afterTheRedeploy = await ConsumersAsync(Queue);
        await SendAndExpectAsync("second", 10);

        await _broker.CloseVictimConnectionsAsync();
        await Task.Delay(Recovery, Token);
        await WaitUntilHealthyAsync(victim);
        var afterTheSecondLoss = await ConsumersAsync(Queue);
        await SendAndExpectAsync("second", 10);

        await second.DisposeAsync();
        await using var third = await RegisterAsync(victim, "third");
        await SendAndExpectAsync("third", 20);
        (afterTheRedeploy, afterTheSecondLoss, await ConsumersAsync(Queue)).Should().Be((1, 1, 1));
    }

    /// <summary>
    ///     The connection is up, but the broker refuses the consumer several times (another one has the queue exclusively).
    ///     Whatever the log level: afterwards one consumer, which handles one message at a time.
    /// </summary>
    [Theory]
    [InlineData(LogLevel.Information, Explicit = true)]
    [InlineData(LogLevel.Error, Explicit = true)]
    [InlineData(LogLevel.None)]
    public async Task ConsumerRefusedSeveralTimes_LeavesOneConsumer_StrictlySerial(LogLevel logLevel)
    {
        var victim = await StartVictimAsync(logLevel);
        var running = 0;
        var mostAtOnce = 0;
        EndpointHandle handle;
        await using (await ConsumeExclusivelyAsync(Queue))
        {
            handle = victim.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<Tick>(Queue,
                async (tick, _) =>
                {
                    var now = Interlocked.Increment(ref running);
                    InterlockedMax(ref mostAtOnce, now);
                    await Task.Delay(100);
                    _received.Enqueue($"serial:{tick.Sequence}");
                    Interlocked.Decrement(ref running);
                }, new RoutedEventConsumerOptions { ConcurrentMessageLimit = 1 });
            await Task.Delay(TimeSpan.FromSeconds(15), Token);
            victim.GetRequiredService<WolverineMessagingHost>().Problem.Should().Contain(Queue);
        }

        await handle.WaitUntilReadyAsync(Token).WaitAsync(Patience, Token);
        await _broker.CloseVictimConnectionsAsync();
        await Task.Delay(Recovery, Token);
        await WaitUntilHealthyAsync(victim);

        (await ConsumersAsync(Queue)).Should().Be(1);
        await SendAndExpectAsync("serial", 20, wait: false);
        mostAtOnce.Should().Be(1);
        await handle.DisposeAsync();
    }

    /// <summary>Two registrations of one queue at the same time: neither disposes the listener of the other by mistake.</summary>
    [Fact]
    public async Task RegisteredTwiceAtTheSameTime_OneConsumerServesTheQueue()
    {
        var victim = await StartVictimAsync();
        for (var round = 1; round <= 10; round++)
        {
            var name = "round-" + round;
            using var barrier = new Barrier(2);
            var handles = await Task.WhenAll(Enumerable.Range(0, 2).Select(_ => Task.Run(() =>
            {
                barrier.SignalAndWait(Token);
                return Register(victim, name);
            }, Token)));
            await Task.WhenAll(handles.Select(h => h.WaitUntilReadyAsync(Token).WaitAsync(Patience, Token)));
            await WaitUntilHealthyAsync(victim);
            await SendAndExpectAsync(name, 5);
            (await ConsumersAsync(Queue)).Should().Be(1, "round {0}", round);
            foreach (var handle in handles)
            {
                await handle.DisposeAsync();
            }
        }
    }

    /// <summary>
    ///     The listener of a failed start is not found (as after an upgrade of Wolverine that logs differently): the event host
    ///     is replaced, but not again with every failed start. Another queue goes on, and its long run is handled once.
    /// </summary>
    [Fact]
    public async Task ListenerOfAFailedStartNotFound_TheHostIsReplacedWithAPause_AndOneConsumerIsLeft()
    {
        var victim = await StartVictimAsync(configure: host => host.TrackListeners = false);
        var messaging = victim.GetRequiredService<WolverineMessagingHost>();
        var longRuns = 0;
        await using var other = victim.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<Tick>(OtherQueue,
            async tick =>
            {
                if (tick.Sequence == 1)
                {
                    Interlocked.Increment(ref longRuns);
                    await Task.Delay(TimeSpan.FromSeconds(15));
                }

                _received.Enqueue($"other:{tick.Sequence}");
            });
        await other.WaitUntilReadyAsync(Token).WaitAsync(Patience, Token);
        EndpointHandle handle;
        await using (await ConsumeExclusivelyAsync(Queue))
        {
            await SendAsync(OtherQueue);
            await TestHelpers.WaitForCondition(() => Volatile.Read(ref longRuns) == 1, Patience);
            handle = Register(victim, "first");
            await TestHelpers.WaitForCondition(() => messaging.HostReplacements == 1, Patience);
            await WaitForAsync([1]);
            await Task.Delay(TimeSpan.FromSeconds(20), Token);

            messaging.HostReplacements.Should().Be(1, "the queue still fails, but the next replacement waits");
            messaging.Problem.Should().Contain(Queue).And.NotContain(OtherQueue);
            await SendAndExpectAsync("other", 10, queue: OtherQueue);
        }

        await handle.WaitUntilReadyAsync(Token).WaitAsync(Patience, Token);
        await WaitUntilHealthyAsync(victim);
        messaging.HostReplacements.Should().Be(2);
        await SendAndExpectAsync("first", 10);
        await SendAndExpectAsync("other", 10, queue: OtherQueue);
        (await ConsumersAsync(Queue), await ConsumersAsync(OtherQueue), longRuns).Should().Be((1, 1, 1));
        await handle.DisposeAsync();
    }

    private static void InterlockedMax(ref int target, int value)
    {
        for (var seen = Volatile.Read(ref target); seen < value; seen = Volatile.Read(ref target))
        {
            Interlocked.CompareExchange(ref target, value, seen);
        }
    }

    private Task<ServiceProvider> StartVictimAsync(LogLevel logLevel = LogLevel.Information,
        Action<WolverineMessagingHost>? configure = null) =>
        StartAsync("Victim", ThrowawayRabbitMq.VictimUser, ThrowawayRabbitMq.VictimPassword, logLevel, configure);

    private EndpointHandle Register(ServiceProvider process, string name, string queue = Queue) =>
        process.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<Tick>(queue, tick =>
        {
            _received.Enqueue($"{name}:{tick.Sequence}");
            return Task.CompletedTask;
        });

    private async Task<EndpointHandle> RegisterAsync(ServiceProvider process, string name, string queue = Queue)
    {
        var handle = Register(process, name, queue);
        await handle.WaitUntilReadyAsync(Token).WaitAsync(Patience, Token);
        return handle;
    }

    private async Task<int> SendAsync(string queue = Queue)
    {
        var sequence = Interlocked.Increment(ref _sequence);
        await await _peer.GetRequiredService<IDistributionEventHubService>()
            .SendAsync(new Uri("queue:" + queue), new Tick(sequence), Token);
        return sequence;
    }

    /// <summary>Sends messages one after the other, or all at once; every one is handled once, by the named handler.</summary>
    private async Task SendAndExpectAsync(string handler, int count, bool wait = true, string queue = Queue)
    {
        List<int> sequences = [];
        for (var i = 0; i < count; i++)
        {
            var sequence = await SendAsync(queue);
            sequences.Add(sequence);
            if (wait)
            {
                await WaitForAsync([sequence]);
            }
        }

        await WaitForAsync(sequences);
        await Task.Delay(500, Token);
        _received.Where(r => sequences.Contains(SequenceOf(r))).Should()
            .BeEquivalentTo(sequences.Select(s => $"{handler}:{s}"));
    }

    private Task WaitForAsync(IReadOnlyCollection<int> sequences) => TestHelpers.WaitForCondition(
        () => _received.Select(SequenceOf).Intersect(sequences).Count() == sequences.Count, Patience,
        TimeSpan.FromMilliseconds(20));

    private static int SequenceOf(string received) => int.Parse(received.Split(':')[1]);

    private static Task WaitUntilHealthyAsync(ServiceProvider process)
    {
        var messaging = process.GetRequiredService<WolverineMessagingHost>();
        return TestHelpers.WaitForCondition(() => messaging.Problem == null, Patience);
    }

    /// <summary>The consumers of a queue as the broker counts them.</summary>
    private async Task<int> ConsumersAsync(string queue) => (await _broker.ListQueuesAsync())
        .Split(" | ", StringSplitOptions.RemoveEmptyEntries)
        .Select(line => line.Split('\t', StringSplitOptions.TrimEntries))
        .Where(f => f.Length == 3 && f[0] == $"{_prefix}-{queue}")
        .Select(f => int.Parse(f[2])).SingleOrDefault(-1);

    /// <summary>Another client takes the queue for itself: the broker refuses every other consumer (403), not the declare.</summary>
    private async Task<IConnection> ConsumeExclusivelyAsync(string queue)
    {
        var factory = new ConnectionFactory { HostName = _broker.Host, Port = _broker.Port, UserName = "guest", Password = "guest" };
        var connection = await factory.CreateConnectionAsync(Token);
        var channel = await connection.CreateChannelAsync(cancellationToken: Token);
        var name = $"{_prefix}-{queue}";
        await channel.QueueDeclareAsync(name, true, false, false, cancellationToken: Token);
        await channel.BasicConsumeAsync(name, false, "holder", false, exclusive: true, null,
            new AsyncEventingBasicConsumer(channel), Token);
        return connection;
    }

    private async Task<ServiceProvider> StartAsync(string name, string user, string password,
        LogLevel logLevel = LogLevel.Information, Action<WolverineMessagingHost>? configure = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(b => b.SetMinimumLevel(logLevel));
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = _prefix;
            o.BrokerHost = _broker.Host;
            o.BrokerPort = (ushort)_broker.Port;
            o.BrokerUser = user;
            o.BrokerPassword = password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = name;
            config.AutomaticallyStartBusDuringStartup = false;
        });
        services.Configure<BrokerTransportOptions>(o => o.SupervisorPause = TimeSpan.FromSeconds(2));
        var provider = services.BuildServiceProvider();
        _processes.Add(provider);
        configure?.Invoke(provider.GetRequiredService<WolverineMessagingHost>());
        await provider.GetRequiredService<IEventHubControl>().StartAsync(Token);
        return provider;
    }
}
