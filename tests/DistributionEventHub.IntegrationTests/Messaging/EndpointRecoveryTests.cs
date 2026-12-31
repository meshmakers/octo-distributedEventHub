using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.RegularExpressions;
using FluentAssertions;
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
///     event endpoints (event host). A broker that is reachable but refuses the login is a fault of every endpoint, one
///     Error each; a broker that is only unreachable is retried for ever without a fault. After every recovery each
///     queue has exactly one consumer.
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

    /// <summary>The broker is reachable but refuses the login: every endpoint faults, the library has to recover.</summary>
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
        // Per supervisor: the event host and the command host count their own failed logins; each keeps the bound of 3
        // the single bus had before the migration.
        var brokerRefused = await _broker.CountRefusedLoginsAsync() - refusedBefore;
        var hostRefused = host.RefusedLogins - hostRefusedBefore;
        var commandsFailed = commands.FailedConnects - commandsFailedBefore;
        hostRefused.Should().BeLessThanOrEqualTo(3,
            "the event host costs one login per round, whatever the number of endpoints");
        commandsFailed.Should().BeLessThanOrEqualTo(3,
            "the command host costs one login per round, whatever the number of endpoints");
        brokerRefused.Should().BeLessThanOrEqualTo(hostRefused + commandsFailed + 1,
            "nothing but the two hosts logs in (broker total " + brokerRefused + ", event host " + hostRefused +
            ", command host " + commandsFailed + ")");
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 3, Patience);
        var faulted = await CheckVictimHealthAsync();
        faulted.Status.Should().Be(HealthStatus.Degraded);
        faulted.Description.Should().Contain(TickQueue).And.Contain(VictimCommand,
            "the command endpoints and the event endpoints are named by their health checks");
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        await AssertOneConsumerPerQueueAsync();
        await AssertEverythingArrivesOnceAsync("after");
        _victimLog.Count("Receive endpoint faulted: ").Should().Be(3, "one Error per endpoint and outage");
        _victimLog.Count("Receive endpoint recovered: ").Should().Be(3);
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
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 3, Patience);
        await _ticks.DisposeAsync();
        await SendTickAsync("removed");
        await _broker.AcceptVictimLoginsAsync();

        await WaitUntilAllEndpointsAsync(healthy: true, _victim, _peer);
        (await RequestAsync(_peer, VictimCommand, "after")).Id.Should().Be("after");
        (await RequestAsync(_victim, PeerCommand, "first")).Id.Should().Be("first");
        _victimLog.Count("Receive endpoint recovered: ").Should().Be(2);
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
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 4, Patience);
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
        await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= 3, Patience);

        var control = _victim.GetRequiredService<IEventHubControl>();
        await control.StopAsync(TestContext.Current.CancellationToken);
        await control.StartAsync(TestContext.Current.CancellationToken);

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
        try
        {
            await TestHelpers.WaitForConditionAsync(async () =>
            {
                var consumers = EventQueueConsumers(await _broker.ListQueuesAsync());
                return consumers.Count > 0 && consumers.Values.All(c => c == 1);
            }, Patience, TimeSpan.FromSeconds(1));
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Not one consumer per queue. Queues: {await _broker.ListQueuesAsync()} " +
                                       $"Victim log: {_victimLog.Tail(40)}", e);
        }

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

    /// <summary>
    ///     The supervisor never probes the exclusive queues of the process (the broadcast service queue, a routed queue
    ///     with a random name) from its own probe connection, so the broker log has no RESOURCE_LOCKED, and the messages
    ///     still arrive. The queues stay exclusive and not durable, as MassTransit
    ///     declares them, and go away with the process.
    /// </summary>
    [Fact]
    public async Task SupervisorProbe_QueuesOfTheProcess_NoChannelExceptionAndGoneWithTheProcess()
    {
        var token = TestContext.Current.CancellationToken;
        var routed = new ConcurrentQueue<string>();
        var control = _victim.GetRequiredService<IEventHubControl>();
        var topic = control.RegisterRoutedEventConsumer<RecoveryTick>("probe-topic", "probe.#", tick =>
        {
            routed.Enqueue(tick.Id);
            return Task.CompletedTask;
        });
        await topic.WaitUntilReadyAsync(token);
        await AssertEverythingArrivesOnceAsync("before");

        // At least three rounds of the supervisor while every queue runs.
        await Task.Delay(WolverineMessagingHost.InitialPause * 3 + TimeSpan.FromSeconds(2), token);

        (await _broker.CountInBrokerLogAsync("resource_locked")).Should().Be(0,
            "a probe of a queue of this process is no channel exception. Victim log: {0}", _victimLog.Tail(20));
        _victim.GetRequiredService<WolverineMessagingHost>().ExclusiveQueueProbes.Should().Be(0,
            "an exclusive queue is never looked for from the probe connection");
        await _peer.GetRequiredService<IDistributionEventHubService>()
            .SendToExchangeAsync("probe-topic", "probe.event", new RecoveryTick { Id = "topic" }, token);
        await TestHelpers.WaitForCondition(() => routed.Contains("topic"), Patience);
        await AssertEverythingArrivesOnceAsync("after");

        var queuesOfTheProcess = await QueuesOfTheVictimProcessAsync();
        queuesOfTheProcess.Should().HaveCount(2, "the service queue and the routed queue. Queues: {0}",
            string.Join(" | ", await _broker.ListQueueFlagsAsync()));
        // name, durable, auto_delete, exclusive, arguments
        queuesOfTheProcess.Should().OnlyContain(q => Regex.IsMatch(q, @"^\S+\tfalse\t(true|false)\ttrue\t"),
            "not durable and exclusive, as MassTransit declares them");

        await control.StopAsync(token);
        await TestHelpers.WaitForConditionAsync(async () => (await QueuesOfTheVictimProcessAsync()).Count == 0,
            Patience, TimeSpan.FromSeconds(1));
        await topic.DisposeAsync();
    }

    /// <summary>
    ///     The exclusive service queue of the process is deleted at the broker while every connection stays up (an
    ///     operator, a policy): the broker cancels the consumer, Wolverine cannot consume from the queue again and its
    ///     listener stops reporting Connected. The supervisor reads that from the listener's own channel and restarts the
    ///     endpoint within <see cref="WolverineMessagingHost.LostListenerRounds" /> rounds (plus the round that sees it
    ///     first), without a passive declare from the probe connection, and the broadcasts reach the process again.
    /// </summary>
    [Fact]
    public async Task ServiceQueueDeletedWhileConnectionsStayUp_RestartedWithinTwoRoundsAndBroadcastsArriveAgain()
    {
        await AssertEverythingArrivesOnceAsync("before");
        var host = _victim.GetRequiredService<WolverineMessagingHost>();
        var serviceQueue = (await QueuesOfTheVictimProcessAsync()).Single().Split('\t')[0];
        var restartsBefore = host.LostListenerRestarts;

        await _broker.DeleteQueueAsync(serviceQueue);
        var deletedAt = DateTime.UtcNow;

        var bound = WolverineMessagingHost.InitialPause * (WolverineMessagingHost.LostListenerRounds + 1) +
                    TimeSpan.FromSeconds(10);
        try
        {
            await TestHelpers.WaitForCondition(() => host.LostListenerRestarts > restartsBefore, bound);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"The endpoint of the deleted queue was not restarted within {bound}. Queues: " +
                                       $"{await _broker.ListQueuesAsync()} Victim log: {_victimLog.Tail(30)}", e);
        }

        var restartedAfter = DateTime.UtcNow - deletedAt;
        await AssertBroadcastArrivesAsync("deleted");
        restartedAfter.Should().BeLessThanOrEqualTo(bound);
        _victimLog.Count("The receive endpoint ").Should().BeGreaterThan(0, "the restart names the lost listener");
        host.ExclusiveQueueProbes.Should().Be(0, "the loss was read from the listener, not from the probe connection");
        (await _broker.CountInBrokerLogAsync("resource_locked")).Should().Be(0,
            "no connection but the listening one touched the exclusive queue");
        await AssertOneConsumerPerQueueAsync();
    }

    /// <summary>
    ///     The broker stays up and drops every connection of the process: its exclusive queues go away with the listening
    ///     connection. After Wolverine reconnected, its listeners cannot consume; the supervisor restarts them within
    ///     <see cref="WolverineMessagingHost.LostListenerRounds" /> rounds (plus the round that sees it first), the queues
    ///     are declared again and the broadcasts arrive with one consumer per queue; at no point is an exclusive queue
    ///     probed from another connection.
    /// </summary>
    [Fact]
    public async Task ExclusiveQueueLostWithItsConnection_DeclaredAgainAndConsumedWithoutResourceLocked()
    {
        await AssertEverythingArrivesOnceAsync("before");
        var host = _victim.GetRequiredService<WolverineMessagingHost>();
        var restartsBefore = host.LostListenerRestarts;

        await _broker.CloseVictimConnectionsAsync();
        var closedAt = DateTime.UtcNow;

        var bound = WolverineMessagingHost.InitialPause * (WolverineMessagingHost.LostListenerRounds + 1) +
                    TimeSpan.FromSeconds(10);
        try
        {
            await TestHelpers.WaitForCondition(() => host.LostListenerRestarts > restartsBefore, bound);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"No endpoint was restarted within {bound} after the connections were closed. " +
                                       $"Queues: {await _broker.ListQueuesAsync()} Victim log: {_victimLog.Tail(30)}", e);
        }

        (DateTime.UtcNow - closedAt).Should().BeLessThanOrEqualTo(bound);
        await AssertBroadcastArrivesAsync("reconnected");
        try
        {
            await TestHelpers.WaitForConditionAsync(async () =>
            {
                var consumers = EventQueueConsumers(await _broker.ListQueuesAsync());
                return consumers.Count > 0 && consumers.Values.All(c => c == 1);
            }, Patience, TimeSpan.FromSeconds(1));
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Not one consumer per queue. Queues: {await _broker.ListQueuesAsync()} " +
                                       $"Victim log: {_victimLog.Tail(40)}", e);
        }

        await AssertEverythingArrivesOnceAsync("after");
        host.ExclusiveQueueProbes.Should().Be(0, "an exclusive queue is never looked for from the probe connection");
        (await _broker.CountInBrokerLogAsync("resource_locked")).Should().Be(0,
            "no connection but the listening one touched the exclusive queue. Victim log: {0}", _victimLog.Tail(20));
    }

    /// <summary>
    ///     AB#11853: Wolverine's endpoint health cannot be read (the read throws in every round). The supervisor must not
    ///     take that as "every listener consumes": it logs one warning for the streak, falls back to the passive declare for
    ///     the exclusive queues, declares a deleted service queue again, and the broadcasts arrive again. The broker logs
    ///     RESOURCE_LOCKED for these fallback probes, which is the accepted cost of this rare case.
    /// </summary>
    [Fact]
    public async Task EndpointHealthUnreadable_ExclusiveQueueFoundByTheFallbackProbeAndDeclaredAgain()
    {
        await AssertEverythingArrivesOnceAsync("before");
        var host = _victim.GetRequiredService<WolverineMessagingHost>();
        host.BeforeEndpointHealthRead = () => throw new InvalidOperationException("endpoint health unreadable (test)");
        var probesBefore = host.ExclusiveQueueProbes;

        await TestHelpers.WaitForCondition(() => host.ExclusiveQueueProbes > probesBefore,
            WolverineMessagingHost.InitialPause * 2 + TimeSpan.FromSeconds(10));
        var serviceQueue = (await QueuesOfTheVictimProcessAsync()).Single().Split('\t')[0];
        var restartsBefore = host.LostListenerRestarts;

        await _broker.DeleteQueueAsync(serviceQueue);

        var bound = WolverineMessagingHost.InitialPause * 2 + TimeSpan.FromSeconds(10);
        try
        {
            await TestHelpers.WaitForCondition(() => host.LostListenerRestarts > restartsBefore, bound);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"The deleted queue was not declared again within {bound} while the endpoint " +
                                       $"health was unreadable. Queues: {await _broker.ListQueuesAsync()} " +
                                       $"Victim log: {_victimLog.Tail(30)}", e);
        }

        await AssertBroadcastArrivesAsync("unreadable");
        _victimLog.Count("The exclusive queue ").Should().BeGreaterThan(0, "the fallback probe found the loss");
        _victimLog.Count("Could not read the state of the receive endpoints; probing").Should().Be(1,
            "the failed health read is a warning once per streak, not once per round");
        (await _broker.CountInBrokerLogAsync("resource_locked")).Should().BeGreaterThan(0,
            "the fallback really probed the exclusive queue from the probe connection");
        await AssertOneConsumerPerQueueAsync();
    }

    /// <summary>
    ///     AB#11853: a process whose supervisor runs many more rounds than the old 5-minute fallback of AB#11783 held
    ///     (60 rounds at the default pause), with a short <see cref="BrokerTransportOptions.SupervisorPause" />. Its
    ///     exclusive queues (service queue, routed queue with a random name) are never probed from the probe connection,
    ///     the broker log has no RESOURCE_LOCKED, no endpoint is restarted for nothing, and the messages still arrive.
    /// </summary>
    [Fact]
    public async Task SteadyState_MoreRoundsThanTheOldFallbackInterval_NoExclusiveProbeAndNoResourceLocked()
    {
        var token = TestContext.Current.CancellationToken;
        var log = new RecoveryLog();
        var steady = await StartAsync("Steady", "guest", "guest", log,
            c => c.AddBroadcastEventConsumer<RecoveryBroadcastConsumer, RecoveryBroadcast>(),
            supervisorPause: TimeSpan.FromMilliseconds(100));
        try
        {
            var routed = new ConcurrentQueue<string>();
            var topic = steady.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<RecoveryTick>(
                "steady-topic", "steady.#", tick =>
                {
                    routed.Enqueue(tick.Id);
                    return Task.CompletedTask;
                });
            await topic.WaitUntilReadyAsync(token);
            var host = steady.GetRequiredService<WolverineMessagingHost>();
            var oldFallbackRounds = (int)(TimeSpan.FromMinutes(5) / WolverineMessagingHost.InitialPause);
            var rounds = oldFallbackRounds * 3;

            await TestHelpers.WaitForCondition(() => host.SupervisorRounds >= rounds, Patience);

            host.ExclusiveQueueProbes.Should().Be(0, "an exclusive queue is never looked for from the probe connection");
            host.LostListenerRestarts.Should().Be(0, "every listener consumed in every round");
            (await _broker.CountInBrokerLogAsync("resource_locked")).Should().Be(0,
                "no probe of an exclusive queue in {0} rounds. Log: {1}", host.SupervisorRounds, log.Tail(20));
            (await _broker.ListQueueFlagsAsync()).Should().Contain(q =>
                    q.Contains("octo::service::steady", StringComparison.OrdinalIgnoreCase) &&
                    Regex.IsMatch(q, @"^\S+\tfalse\t(true|false)\ttrue\t"),
                "the service queue of the process is exclusive, so the test covers an exclusive queue");
            await _peer.GetRequiredService<IDistributionEventHubService>()
                .SendToExchangeAsync("steady-topic", "steady.event", new RecoveryTick { Id = "steady" }, token);
            await TestHelpers.WaitForCondition(() => routed.Contains("steady"), Patience);
            await topic.DisposeAsync();
        }
        finally
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            await steady.GetRequiredService<IEventHubControl>().StopAsync(timeout.Token);
            await steady.DisposeAsync();
        }
    }

    /// <summary>Publishes a broadcast until the victim received it (its service queue may still be coming back).</summary>
    private async Task AssertBroadcastArrivesAsync(string id)
    {
        var hub = _peer.GetRequiredService<IDistributionEventHubService>();
        try
        {
            await TestHelpers.WaitForConditionAsync(async () =>
            {
                await hub.PublishAsync(new RecoveryBroadcast { Id = id }, TestContext.Current.CancellationToken);
                return _received.Count("broadcast", id) > 0;
            }, Patience, TimeSpan.FromSeconds(2));
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"No broadcast {id}. Queues: {await _broker.ListQueuesAsync()} " +
                                       $"Victim log: {_victimLog.Tail(30)}", e);
        }
    }

    private async Task<List<string>> QueuesOfTheVictimProcessAsync() => (await _broker.ListQueueFlagsAsync())
        .Where(q => q.Contains("octo::service::victim", StringComparison.OrdinalIgnoreCase) ||
                    q.Contains("probe-topic-", StringComparison.Ordinal))
        .ToList();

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
        _victimLog.Count("Receive endpoint faulted: ").Should().Be(0);
    }

    /// <summary>
    ///     Every endpoint of the victim (broadcast and tick on the event host, the command endpoint) reported its fault:
    ///     one Error per endpoint and outage in the log of the process.
    /// </summary>
    private async Task WaitUntilEveryEndpointGaveUpAsync(int count = 3)
    {
        try
        {
            await TestHelpers.WaitForCondition(() => _victimLog.Count("Receive endpoint faulted: ") >= count, Patience);
        }
        catch (TimeoutException e)
        {
            throw new TimeoutException($"Only {_victimLog.Count("Receive endpoint faulted: ")} of {count} endpoints " +
                                       $"faulted. Log: {_victimLog.Tail(30)}", e);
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

    /// <summary>
    ///     The connection is lost while a stopped registration still works on a message: its listener does not come back
    ///     with the connection. The broker delivers the message again, to the registration that serves the queue now.
    ///     When the held run ends, the client tells the other listeners about that loss, long after they recovered, and
    ///     Wolverine reports them as not connected from then on, although they consume: neither may a stopped listener be
    ///     taken for lost (the message it is handling would be delivered again) nor the stop of the hub wait in vain.
    /// </summary>
    [Fact]
    public async Task ConnectionLostDuringALongRunOfAStoppedRegistration_OnlyTheNewRegistrationConsumes()
    {
        _victim.GetRequiredService<WolverineMessagingHost>().EndpointStopTimeout = TimeSpan.FromSeconds(2);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        try
        {
            await _ticks.DisposeAsync();
            var control = _victim.GetRequiredService<IEventHubControl>();
            var old = control.RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, async tick =>
            {
                _received.Add("old", tick.Id);
                await release.Task;
            });
            await old.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await SendTickAsync("long");
            await TestHelpers.WaitForCondition(() => _received.Count("old", "long") == 1, Patience);
            await old.DisposeAsync();
            var current = control.RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, async tick =>
            {
                _received.Add("current", tick.Id);
                await Task.Delay(tick.Id == "slow" ? 6000 : 0);
            });
            await current.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            // Registered until the hub stops.
            await control.RegisterRoutedEventConsumer<RecoveryTick>("recovery::other", _ => Task.CompletedTask)
                .WaitUntilReadyAsync(TestContext.Current.CancellationToken);

            await _broker.CloseVictimConnectionsAsync();

            await TestHelpers.WaitForCondition(() => _received.Count("current", "long") == 1, Patience);
            // Longer than the recovery interval of the client (5 s) and a round of the supervisor.
            await Task.Delay(TimeSpan.FromSeconds(12), TestContext.Current.CancellationToken);
            var queues = await _broker.ListQueuesAsync();
            EventQueueConsumers(queues).Single(q => q.Key.Contains("ticks")).Value
                .Should().Be(1, "only the current registration consumes. Queues: {0}", queues);
            for (var i = 0; i < 10; i++)
            {
                await SendTickAsync("after-" + i);
            }

            await TestHelpers.WaitForCondition(
                () => Enumerable.Range(0, 10).All(i => _received.Count("current", "after-" + i) == 1), Patience);
            Enumerable.Range(0, 10).Sum(i => _received.Count("old", "after-" + i)).Should().Be(0);
            _received.Count("old", "long").Should().Be(1);

            await SendTickAsync("slow");
            await TestHelpers.WaitForCondition(() => _received.Count("current", "slow") == 1, Patience);
            await current.DisposeAsync();
            release.TrySetResult();
            var last = control.RegisterRoutedEventConsumer<RecoveryTick>(TickQueue, tick =>
            {
                _received.Add("last", tick.Id);
                return Task.CompletedTask;
            });
            await last.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await Task.Delay(TimeSpan.FromSeconds(6), TestContext.Current.CancellationToken);
            var clock = Stopwatch.StartNew();
            await control.StopAsync(TestContext.Current.CancellationToken);
            TestContext.Current.TestOutputHelper?.WriteLine($"RESULT stopped after {clock.Elapsed}");
            (_received.Count("current", "slow"), _received.Count("last", "slow"), clock.Elapsed < TimeSpan.FromSeconds(10))
                .Should().Be((1, 0, true), "a run that outlives the stop is acknowledged on its own channel, and the stop of " +
                    "the hub waits for nothing. It took {0}", clock.Elapsed);
        }
        finally
        {
            release.TrySetResult();
        }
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
                process.GetRequiredService<HealthCheckService>()
                    .CheckHealthAsync(r => r.Name == "masstransit-bus").GetAwaiter().GetResult()
                    .Status == HealthStatus.Healthy == healthy &&
                process.GetRequiredService<CommandConsumerHost>().Endpoints
                    .All(e => e.IsConsuming == healthy) &&
                process.GetRequiredService<HealthCheckService>()
                    .CheckHealthAsync(r => r.Name == "EventHubEvents").GetAwaiter().GetResult()
                    .Status == HealthStatus.Healthy == healthy), Patience);
        }
        catch (TimeoutException e)
        {
            var states = processes.Select(process =>
                "bus: " + process.GetRequiredService<HealthCheckService>()
                    .CheckHealthAsync(r => r.Name == "masstransit-bus").GetAwaiter().GetResult().Status +
                "; commands: " + string.Join(", ",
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
        Action<IDistributionEventHubConfiguration> register, TimeSpan? supervisorPause = null)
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
        if (supervisorPause is { } pause)
        {
            services.Configure<BrokerTransportOptions>(o => o.SupervisorPause = pause);
        }

        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        return provider;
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
