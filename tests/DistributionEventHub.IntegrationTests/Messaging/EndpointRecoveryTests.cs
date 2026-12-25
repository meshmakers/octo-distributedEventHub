using System.Collections.Concurrent;
using FluentAssertions;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Receive endpoints after a broker outage: the command endpoints (own connection of the command consumer host), the
///     event endpoints (event host) and the idle endpoint of the MassTransit bus. A broker that is reachable but refuses
///     the login ends the receive loop of an endpoint of the bus for good and is a fault of the others; a broker that is
///     only unreachable is retried for ever. After every recovery each queue has exactly one consumer.
/// </summary>
[Trait("Category", "Integration")]
public class EndpointRecoveryTests : IAsyncLifetime
{
    private const string TickQueue = "recovery::ticks";
    private const string VictimCommand = "recovery::victim";
    private const string PeerCommand = "recovery::peer";

    private static readonly TimeSpan Patience = TimeSpan.FromSeconds(90);

    private readonly string _prefix = $"recovery-{Guid.NewGuid():N}";
    private readonly RecoveryLedger _received = new();
    private readonly RecoveryLog _victimLog = new();
    private readonly RecoveryLog _peerLog = new();
    private readonly GaveUpObserver _gaveUp = new();
    private ThrowawayRabbitMq _broker = null!;
    private ServiceProvider _victim = null!;
    private ServiceProvider _peer = null!;
    private EndpointHandle _ticks = null!;

    public async ValueTask InitializeAsync()
    {
        _broker = await ThrowawayRabbitMq.StartAsync();
        _peer = await StartAsync("Peer", "guest", "guest", _peerLog, _ => { });
        _peer.GetRequiredService<IEventHubControl>().RegisterCommandConsumer<RecoveryCommand>(PeerCommand,
            (command, respond) => respond(new RecoveryReply { Id = command.Id }));
        _victim = await StartAsync("Victim", ThrowawayRabbitMq.VictimUser, ThrowawayRabbitMq.VictimPassword,
            _victimLog, c => c.AddBroadcastEventConsumer<RecoveryBroadcastConsumer, RecoveryBroadcast>());

        _victim.GetRequiredService<IBusControl>().ConnectReceiveEndpointObserver(_gaveUp);
        var control = _victim.GetRequiredService<IEventHubControl>();
        _ticks = control.RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, tick =>
        {
            _received.Add("tick", tick.Id);
            return Task.CompletedTask;
        });
        var commands = control.RegisterCommandConsumer<RecoveryCommand>(VictimCommand, (command, respond) =>
        {
            _received.Add("command", command.Id);
            return respond(new RecoveryReply { Id = command.Id });
        });
        await _ticks.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await commands.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var provider in new[] { _victim, _peer })
        {
            if (provider == null)
            {
                continue;
            }

            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            try
            {
                await provider.GetRequiredService<IEventHubControl>().StopAsync(timeout.Token);
            }
            catch
            {
                // The broker may be gone; the container is removed anyway.
            }

            await provider.DisposeAsync();
        }

        await _broker.DisposeAsync();
    }

    /// <summary>The broker is reachable but refuses the login: MassTransit gives up, the library has to recover.</summary>
    [Fact]
    public async Task RefusedLogin_EveryEndpointReceivesAgainInTheSameProcess()
    {
        await AssertEverythingArrivesOnceAsync("before");

        await _broker.RefuseVictimLoginsAsync();
        await WaitUntilEveryEndpointGaveUpAsync();
        var refusedBefore = await _broker.CountRefusedLoginsAsync();
        var host = _victim.GetRequiredService<WolverineMessagingHost>();
        var hostRefusedBefore = host.RefusedLogins;
        var commands = _victim.GetRequiredService<CommandConsumerHost>();
        var commandsFailedBefore = commands.FailedConnects;
        await SendTickAsync("queued");
        var queuesAfterSend = await _broker.ListQueuesAsync();
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Broker login still fails") >= 2, Patience);
        // Per supervisor: the event host and the command host count their own failed logins; the bus supervisor is
        // everything else the broker refused. Each keeps the bound of 3 the single bus had before the migration.
        var brokerRefused = await _broker.CountRefusedLoginsAsync() - refusedBefore;
        var hostRefused = host.RefusedLogins - hostRefusedBefore;
        var commandsFailed = commands.FailedConnects - commandsFailedBefore;
        hostRefused.Should().BeLessThanOrEqualTo(3,
            "the event host costs one login per round, whatever the number of endpoints");
        commandsFailed.Should().BeLessThanOrEqualTo(3,
            "the command host costs one login per round, whatever the number of endpoints");
        (brokerRefused - hostRefused - commandsFailed).Should().BeLessThanOrEqualTo(3,
            "the bus supervisor costs one login per round, whatever the number of endpoints (broker total " +
            brokerRefused + ", event host " + hostRefused + ", command host " + commandsFailed + ")");
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 4, Patience);
        var faulted = await CheckVictimHealthAsync();
        faulted.Status.Should().Be(HealthStatus.Degraded);
        faulted.Description.Should().Contain(TickQueue).And.Contain(VictimCommand,
            "the command endpoints and the event endpoints are named by their health checks");
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        await AssertOneConsumerPerQueueAsync();
        await AssertEverythingArrivesOnceAsync("after");
        _victimLog.Count("Receive endpoint faulted: ").Should().Be(4, "one Error per endpoint and outage");
        _victimLog.Count("Receive endpoint recovered: ").Should().Be(4);
        (await CheckVictimHealthAsync()).Status.Should().Be(HealthStatus.Healthy);
        _received.Count("tick", "queued").Should().Be(1,
            "a tick sent during the outage waits in the durable queue. Queues after the send: " + queuesAfterSend +
            " at the end: " + await _broker.ListQueuesAsync() + " Peer log: " + _peerLog.Tail(40));
    }

    /// <summary>
    ///     An endpoint removed during the outage stays removed; the others recover (broadcast, command and bus endpoint,
    ///     which a handler keeps active). The first command of the process after the outage must still get its reply.
    /// </summary>
    [Fact]
    public async Task EndpointRemovedDuringTheOutage_IsNotStartedAgain()
    {
        await _broker.RefuseVictimLoginsAsync();
        await WaitUntilEveryEndpointGaveUpAsync();
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 4, Patience);
        await _ticks.DisposeAsync();
        await SendTickAsync("removed");
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        (await RequestAsync(_peer, VictimCommand, "after")).Id.Should().Be("after");
        (await RequestAsync(_victim, PeerCommand, "first")).Id.Should().Be("first");
        _victimLog.Count("Receive endpoint recovered: ").Should().Be(3);
        _received.Count("tick", "removed").Should().Be(0);

        // The message is still in the durable queue: a new registration under the same name gets it, so nobody else did.
        var received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        _victim.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, tick =>
        {
            received.TrySetResult(tick.Id);
            return Task.CompletedTask;
        });
        (await received.Task.WaitAsync(Patience, TestContext.Current.CancellationToken)).Should().Be("removed");
    }

    /// <summary>
    ///     A command endpoint removed during the outage stays removed: no consumer and no queue of it after the others
    ///     recovered.
    /// </summary>
    [Fact]
    public async Task CommandEndpointRemovedDuringTheOutage_IsNotStartedAgain()
    {
        const string removedCommand = "recovery::removed";
        var control = _victim.GetRequiredService<IEventHubControl>();
        var removed = control.RegisterCommandConsumer<RecoveryCommand>(removedCommand,
            (command, respond) => respond(new RecoveryReply { Id = command.Id }));
        await removed.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        (await RequestAsync(_peer, removedCommand, "before")).Id.Should().Be("before");

        await _broker.RefuseVictimLoginsAsync();
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 5, Patience);
        await removed.DisposeAsync();
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        (await RequestAsync(_peer, VictimCommand, "after")).Id.Should().Be("after");
        var queues = await _broker.ListQueuesAsync();
        queues.Should().NotContain("::removed", "the removed command endpoint declared nothing after the outage");
        _victim.GetRequiredService<CommandConsumerHost>().Endpoints.Select(e => e.Name)
            .Should().NotContain(n => n.Contains("::removed"));
        await AssertOneConsumerPerQueueAsync();
    }

    /// <summary>
    ///     A process that stops and starts its bus during the outage: the command host and the event host start again
    ///     with their endpoints, the bus skips the faulted ones, so the start succeeds without them.
    /// </summary>
    [Fact]
    public async Task BusStoppedAndStartedDuringTheOutage_EveryEndpointReceivesAgain()
    {
        await AssertEverythingArrivesOnceAsync("before");
        await _broker.RefuseVictimLoginsAsync();
        await WaitUntilEveryEndpointGaveUpAsync();
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 4, Patience);

        var control = _victim.GetRequiredService<IEventHubControl>();
        await control.StopAsync(TestContext.Current.CancellationToken);
        try
        {
            await control.StartAsync(TestContext.Current.CancellationToken);
        }
        catch (Exception e)
        {
            throw new InvalidOperationException("Start failed. Gave up before the stop: " +
                                                string.Join(", ", _gaveUp.Endpoints.Keys) + ". Bus endpoints now: " +
                                                string.Join(", ", _victim.GetRequiredService<IBusControl>()
                                                    .CheckHealth().Endpoints.Select(x => $"{x.Key}={x.Value.Status}")) +
                                                ". Faults: " + string.Join(" | ", _gaveUp.LastFaults) +
                                                ". Log: " + _victimLog.Tail(30), e);
        }

        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        await AssertEverythingArrivesOnceAsync("after");
        (await CheckVictimHealthAsync()).Status.Should().Be(HealthStatus.Healthy);
    }

    /// <summary>
    ///     The broker stays up and only drops the connections of one service: the auto-delete queues of that service go
    ///     away with them, and the supervisor declares them again, so commands to the service arrive again.
    /// </summary>
    [Fact]
    public async Task ConnectionsLostWhileBrokerRuns_AutoDeleteQueuesAreDeclaredAgain()
    {
        await AssertEverythingArrivesOnceAsync("before");

        await _broker.CloseVictimConnectionsAsync();

        await TestHelpers.WaitForConditionAsync(async () =>
        {
            try
            {
                return (await RequestAsync(_peer, VictimCommand, "lost")).Id == "lost";
            }
            catch (Exception)
            {
                return false;
            }
        }, Patience, TimeSpan.FromSeconds(1));
        await TestHelpers.WaitForConditionAsync(async () =>
        {
            var consumers = EventQueueConsumers(await _broker.ListQueuesAsync());
            return consumers.Count > 0 && consumers.Values.All(c => c == 1);
        }, Patience, TimeSpan.FromSeconds(1));
        await AssertOneConsumerPerQueueAsync();
        await AssertEverythingArrivesOnceAsync("after");
    }

    /// <summary>
    ///     The supervisor probes the broker every round with one connection of its own that it keeps: while the broker runs
    ///     and nothing is lost, a round opens no new connection (the broker counts the logins it accepted).
    /// </summary>
    [Fact]
    public async Task SupervisorProbe_DoesNotOpenANewConnectionPerRound()
    {
        await AssertEverythingArrivesOnceAsync("before");
        // The first rounds open the probe connection; after that nothing may log in.
        await Task.Delay(WolverineMessagingHost.InitialPause * 2 + TimeSpan.FromSeconds(2),
            TestContext.Current.CancellationToken);
        var opened = await _broker.CountVictimConnectionsOpenedAsync();

        // At least six rounds.
        await Task.Delay(WolverineMessagingHost.InitialPause * 6 + TimeSpan.FromSeconds(2),
            TestContext.Current.CancellationToken);

        (await _broker.CountVictimConnectionsOpenedAsync()).Should().Be(opened,
            "a round of the supervisor reuses its probe connection instead of logging in again");
        await AssertEverythingArrivesOnceAsync("after");
    }

    /// <summary>The broker only goes away and comes back: MassTransit reconnects, no endpoint gives up.</summary>
    [Fact]
    public async Task BrokerStoppedAndStarted_EveryEndpointReceivesAgainAndNoneGaveUp()
    {
        await AssertEverythingArrivesOnceAsync("before");

        await _broker.StopBrokerAsync();
        await WaitUntilAllEndpointsAsync(healthy: false, _victim, _peer);
        await _broker.StartBrokerAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        // Healthy means received from now on: at that moment every event queue has its consumer, not none and not a stale one.
        await AssertOneConsumerPerQueueAsync();
        await AssertEverythingArrivesOnceAsync("after");
        _gaveUp.Endpoints.Should().BeEmpty("an unreachable broker is retried for ever");
        _victimLog.Count("Receive endpoint faulted: ").Should().Be(0);
    }

    /// <summary>
    ///     The endpoints of the bus (the command endpoint and the bus endpoint, which a handler keeps alive); broadcast and ticks run on the event host, which reports
    ///     through its health check and its log. Read from the endpoint events, not from MassTransit's log: its log
    ///     context belongs to the first bus of the process, which is the peer's.
    /// </summary>
    private async Task WaitUntilEveryEndpointGaveUpAsync(int count = 1)
    {
        try
        {
            await TestHelpers.WaitForCondition(() => _gaveUp.Endpoints.Count >= count, Patience);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Only these endpoints gave up: {string.Join(", ", _gaveUp.Endpoints.Keys)}. " +
                                       $"Last faults: {string.Join(" | ", _gaveUp.LastFaults)}", e);
        }
    }

    private async Task AssertOneConsumerPerQueueAsync()
    {
        var queues = await _broker.ListQueuesAsync();
        var because = "every endpoint has one consumer, none and a stale one lose messages. Queues: " + queues;
        var consumers = EventQueueConsumers(queues);
        consumers.Should().NotBeEmpty(because).And.OnlyContain(q => q.Value == 1, because);
        consumers.Keys.Should().Contain(q => q.Contains("::victim"), "the command queue of the victim is listed");
        consumers.Keys.Should().Contain(q => q.Contains("::peer"), "the command queue of the peer is listed");
    }

    /// <summary>Consumers per event queue (the routed tick queue and the broadcast queues) from the broker's queue list.</summary>
    private static Dictionary<string, int> EventQueueConsumers(string queueList) => queueList
        .Split([" | ", "\n"], StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
        .Select(line => line.Split(['\t', ' '], StringSplitOptions.RemoveEmptyEntries))
        .Where(f => f.Length >= 3 && (f[0].Contains("ticks") || f[0].Contains("octo::service::") ||
                                      f[0].Contains("::victim") || f[0].Contains("::peer")) &&
                    int.TryParse(f[^1], out _))
        .ToDictionary(f => f[0], f => int.Parse(f[^1]));

    /// <summary>The bus endpoints and the event host of every process are healthy, or all of them are not.</summary>
    private static async Task WaitUntilAllEndpointsAsync(bool healthy, params ServiceProvider[] processes)
    {
        try
        {
            await TestHelpers.WaitForCondition(() => processes.All(process =>
                process.GetRequiredService<IBusControl>().CheckHealth().Endpoints.Values
                    .All(e => e.Status == BusHealthStatus.Healthy == healthy) &&
                process.GetRequiredService<CommandConsumerHost>().Endpoints
                    .All(e => e.IsConsuming == healthy) &&
                process.GetRequiredService<HealthCheckService>()
                    .CheckHealthAsync(r => r.Name == "EventHubEvents").GetAwaiter().GetResult()
                    .Status == HealthStatus.Healthy == healthy), Patience);
        }
        catch (TimeoutException e)
        {
            var states = processes.Select(process =>
                "bus: " + string.Join(", ", process.GetRequiredService<IBusControl>().CheckHealth().Endpoints
                    .Select(x => $"{x.Key}={x.Value.Status}")) + "; commands: " + string.Join(", ",
                    process.GetRequiredService<CommandConsumerHost>().Endpoints
                        .Select(e => $"{e.Name}={e.IsConsuming}")) + "; events: " + process
                    .GetRequiredService<HealthCheckService>().CheckHealthAsync(r => r.Name == "EventHubEvents")
                    .GetAwaiter().GetResult().Status);
            throw new TimeoutException($"Not all endpoints are {(healthy ? "healthy" : "unhealthy")}: " +
                                       string.Join(" || ", states), e);
        }
    }

    /// <summary>The bus endpoints (<c>EventHubEndpoints</c>) and the event endpoints (<c>EventHubEvents</c>) as one result.</summary>
    private async Task<(HealthStatus Status, string Description)> CheckVictimHealthAsync()
    {
        var report = await _victim.GetRequiredService<HealthCheckService>()
            .CheckHealthAsync(r => r.Name is "EventHubEndpoints" or "EventHubEvents",
                TestContext.Current.CancellationToken);
        report.Entries.Keys.Should().BeEquivalentTo("EventHubEndpoints", "EventHubEvents");
        return (report.Entries.Values.Min(e => e.Status),
            string.Join(" | ", report.Entries.Values.Select(e => e.Description)));
    }

    private async Task SendTickAsync(string id) => await await _peer.GetRequiredService<IDistributionEventHubService>()
        .SendAsync(new Uri($"queue:{TickQueue}"), new RecoveryTick { Id = id }, TestContext.Current.CancellationToken);

    /// <summary>
    ///     Broadcast, routed event, command to the victim with its reply, and a command of the victim whose reply comes back
    ///     on its bus endpoint. A second message per queue is the end marker: whatever was delivered twice is there by then.
    /// </summary>
    private async Task AssertEverythingArrivesOnceAsync(string id)
    {
        var token = TestContext.Current.CancellationToken;
        var hub = _peer.GetRequiredService<IDistributionEventHubService>();
        foreach (var suffix in new[] { "", "-end" })
        {
            await hub.PublishAsync(new RecoveryBroadcast { Id = id + suffix }, token);
            await SendTickAsync(id + suffix);
            (await RequestAsync(_peer, VictimCommand, id + suffix)).Id.Should().Be(id + suffix);
            (await RequestAsync(_victim, PeerCommand, id + suffix)).Id.Should().Be(id + suffix);
        }

        try
        {
            await TestHelpers.WaitForCondition(
                () => _received.Count("broadcast", id + "-end") > 0 && _received.Count("tick", id + "-end") > 0,
                Patience);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Not received by the victim: broadcast {_received.Count("broadcast", id)}/" +
                                       $"{_received.Count("broadcast", id + "-end")}, tick {_received.Count("tick", id)}/" +
                                       $"{_received.Count("tick", id + "-end")} (plain/end). Queues: {await _broker.ListQueuesAsync()} " +
                                       $"Victim log: {_victimLog.Tail(30)} Peer log: {_peerLog.Tail(15)}", e);
        }
        foreach (var kind in new[] { "broadcast", "tick", "command" })
        {
            _received.Count(kind, id).Should().Be(1, "the {0} must arrive exactly once", kind);
        }
    }

    private static Task<RecoveryReply> RequestAsync(ServiceProvider sender, string command, string id) =>
        sender.GetRequiredService<IDistributionEventHubService>()
            .GetCommandResponseAsync<RecoveryCommand, RecoveryReply>(command,
                new RecoveryCommand { Id = id }, TestContext.Current.CancellationToken, TimeSpan.FromSeconds(20));

    private async Task<ServiceProvider> StartAsync(string name, string user, string password, ILoggerProvider? log,
        Action<IDistributionEventHubConfiguration> register)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            b.SetMinimumLevel(LogLevel.Debug);
            if (log != null)
            {
                b.AddProvider(log);
            }
        });
        services.AddSingleton(_received);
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
            register(config);
        });

        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        return provider;
    }

    private sealed class GaveUpObserver : IReceiveEndpointObserver
    {
        private readonly ConcurrentDictionary<Uri, string> _lastFaults = new();

        public ConcurrentDictionary<Uri, IReceiveEndpoint> Endpoints { get; } = new();

        public IEnumerable<string> LastFaults => _lastFaults.Select(f => $"{f.Key}: {f.Value}");

        public Task Ready(ReceiveEndpointReady ready) => Task.CompletedTask;

        public Task Stopping(ReceiveEndpointStopping stopping) => Task.CompletedTask;

        public Task Completed(ReceiveEndpointCompleted completed) => Task.CompletedTask;

        public Task Faulted(ReceiveEndpointFaulted faulted)
        {
            _lastFaults[faulted.InputAddress] =
                $"{faulted.Exception?.GetType().Name} ({faulted.Exception?.GetBaseException().GetType().Name})";
            if (faulted.Exception is ConnectionException { IsTransient: false })
            {
                Endpoints[faulted.InputAddress] = faulted.ReceiveEndpoint;
            }

            return Task.CompletedTask;
        }
    }
}

public record RecoveryBroadcast
{
    public string Id { get; init; } = null!;
}

public record RecoveryTick
{
    public string Id { get; init; } = null!;
}

public record RecoveryCommand
{
    public string Id { get; init; } = null!;
}

public record RecoveryReply
{
    public string Id { get; init; } = null!;
}

public sealed class RecoveryLedger
{
    private readonly ConcurrentQueue<(string Kind, string Id)> _entries = new();

    public void Add(string kind, string id) => _entries.Enqueue((kind, id));

    public int Count(string kind, string id) => _entries.Count(e => e == (kind, id));
}

public sealed class RecoveryBroadcastConsumer(RecoveryLedger ledger) : IDistributedConsumer<RecoveryBroadcast>
{
    public Task ConsumeAsync(IDistributedContext<RecoveryBroadcast> context)
    {
        ledger.Add("broadcast", context.Message.Id);
        return Task.CompletedTask;
    }
}

/// <summary>Collects every log line of one process.</summary>
public sealed class RecoveryLog : ILoggerProvider, ILogger
{
    private readonly ConcurrentQueue<(LogLevel Level, string Message)> _entries = new();

    public IReadOnlyCollection<(LogLevel Level, string Message)> Entries => _entries.ToArray();

    public int Count(string start) => _entries.Count(e => e.Message.StartsWith(start, StringComparison.Ordinal));

    /// <summary>The last log lines of the process, to explain a failed assertion.</summary>
    public string Tail(int count) => string.Join(" // ", _entries.Where(e => e.Level >= LogLevel.Information)
        .TakeLast(count).Select(e => $"{e.Level}: {(e.Message.Length > 160 ? e.Message[..160] : e.Message)}"));

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter) => _entries.Enqueue((logLevel, formatter(state, exception)));

    public void Dispose()
    {
    }
}
