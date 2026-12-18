using System.Collections.Concurrent;
using FluentAssertions;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Receive endpoints after a broker outage. A broker that is reachable but refuses the login makes MassTransit end
///     the receive loop of an endpoint for good; a broker that is only unreachable does not.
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
    private readonly GaveUpObserver _gaveUp = new();
    private ThrowawayRabbitMq _broker = null!;
    private ServiceProvider _victim = null!;
    private ServiceProvider _peer = null!;

    public async ValueTask InitializeAsync()
    {
        _broker = await ThrowawayRabbitMq.StartAsync();
        _peer = await StartAsync("Peer", "guest", "guest", null, _ => { });
        _peer.GetRequiredService<IEventHubControl>().RegisterCommandConsumer<RecoveryCommand>(PeerCommand,
            (command, respond) => respond(new RecoveryReply { Id = command.Id }));
        _victim = await StartAsync("Victim", ThrowawayRabbitMq.VictimUser, ThrowawayRabbitMq.VictimPassword,
            _victimLog, c => c.AddBroadcastEventConsumer<RecoveryBroadcastConsumer, RecoveryBroadcast>());

        _victim.GetRequiredService<IBusControl>().ConnectReceiveEndpointObserver(_gaveUp);
        var control = _victim.GetRequiredService<IEventHubControl>();
        var ticks = control.RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, tick =>
        {
            _received.Add("tick", tick.Id);
            return Task.CompletedTask;
        });
        var commands = control.RegisterCommandConsumer<RecoveryCommand>(VictimCommand, (command, respond) =>
        {
            _received.Add("command", command.Id);
            return respond(new RecoveryReply { Id = command.Id });
        });
        await ticks.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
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

    /// <summary>MassTransit alone: Stop and Start of the same endpoint bring it back with its consumers, once.</summary>
    [Fact]
    public async Task Spike_StopAndStart_RevivesEveryKindOfEndpoint()
    {
        await AssertEverythingArrivesOnceAsync("before");

        await _broker.RefuseVictimLoginsAsync();
        await WaitUntilEveryEndpointGaveUpAsync();
        await SendTickAsync("queued");
        await _broker.AcceptVictimLoginsAsync();

        await Task.WhenAll(_gaveUp.Endpoints.Values.Select(async endpoint =>
        {
            await endpoint.Stop(TestContext.Current.CancellationToken);
            await endpoint.Start(CancellationToken.None).Ready.WaitAsync(Patience, TestContext.Current.CancellationToken);
        }));

        await TestHelpers.WaitForCondition(() => _received.Count("tick", "queued") > 0, Patience);
        await AssertEverythingArrivesOnceAsync("after");
        _received.Count("tick", "queued").Should().Be(1);
    }

    /// <summary>The broker is reachable but refuses the login: MassTransit gives up, the library has to recover.</summary>
    [Fact]
    public async Task RefusedLogin_EveryEndpointReceivesAgainInTheSameProcess()
    {
        await AssertEverythingArrivesOnceAsync("before");

        await _broker.RefuseVictimLoginsAsync();
        await WaitUntilEveryEndpointGaveUpAsync();
        await SendTickAsync("queued");
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        await AssertEverythingArrivesOnceAsync("after");
        _received.Count("tick", "queued").Should().Be(1, "a tick sent during the outage waits in the durable queue");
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
        await AssertEverythingArrivesOnceAsync("after");
        _gaveUp.Endpoints.Should().BeEmpty("an unreachable broker is retried for ever");
    }

    /// <summary>
    ///     Broadcast, ticks, command and the reply endpoint of the bus. Read from the endpoint events, not from MassTransit's
    ///     log: its log context belongs to the first bus of the process, which is the peer's.
    /// </summary>
    private async Task WaitUntilEveryEndpointGaveUpAsync()
    {
        try
        {
            await TestHelpers.WaitForCondition(() => _gaveUp.Endpoints.Count >= 4, Patience);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Only these endpoints gave up: {string.Join(", ", _gaveUp.Endpoints.Keys)}. " +
                                       $"Last faults: {string.Join(" | ", _gaveUp.LastFaults)}", e);
        }
    }

    private static Task WaitUntilAllEndpointsAsync(bool healthy, params ServiceProvider[] processes) =>
        TestHelpers.WaitForCondition(() => processes.All(process => process.GetRequiredService<IBusControl>()
            .CheckHealth().Endpoints.Values.All(e => e.Status == BusHealthStatus.Healthy == healthy)), Patience);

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

        await TestHelpers.WaitForCondition(
            () => _received.Count("broadcast", id + "-end") > 0 && _received.Count("tick", id + "-end") > 0, Patience);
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

    public ILogger CreateLogger(string categoryName) => this;

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception,
        Func<TState, Exception?, string> formatter) => _entries.Enqueue((logLevel, formatter(state, exception)));

    public void Dispose()
    {
    }
}
