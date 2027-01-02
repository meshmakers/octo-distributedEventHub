using System.Collections.Concurrent;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.ErrorHandling;
using Wolverine.RabbitMQ;
using Wolverine.RabbitMQ.Internal;
using Wolverine.Runtime;
using Wolverine.Runtime.Handlers;
using Wolverine.Transports;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Runs the broadcast and routed events on Wolverine. Wolverine lives in a host of its own, started and stopped
///     with the event hub, so the service host keeps its registrations and the bus can still be started on demand.
///     The topology is declared by this class with the RabbitMQ client (Wolverine auto-provisions nothing), the
///     receive endpoints are added and removed at runtime, and the messages keep the MassTransit envelope so that
///     instances of earlier versions on the same broker still understand them.
/// </summary>
internal sealed class WolverineMessagingHost : IEventMessaging, IEventEndpointStates, IAsyncDisposable, IDisposable
{
    /// <summary>
    ///     Pause between two rounds of the supervisor while all is well, and the first one after a failure (the default of
    ///     <see cref="BrokerTransportOptions.SupervisorPause" />).
    /// </summary>
    internal static readonly TimeSpan InitialPause = TimeSpan.FromSeconds(5);

    /// <summary>
    ///     The longest pause while the broker is not reachable. The supervisor is the only one that brings the queues back
    ///     (a restarted broker lost its non-durable ones), so the pause is also the delay between the broker's return and the
    ///     events flowing again; a probe of an unreachable broker costs one refused connection. MassTransit 8.5.12 was back
    ///     after about 15 s.
    /// </summary>
    internal static readonly TimeSpan MaximumPause = TimeSpan.FromSeconds(10);

    /// <summary>The pause after a refused login: every probe is a failed login, so they are far apart.</summary>
    internal static readonly TimeSpan LoginRefusedPause = TimeSpan.FromSeconds(60);

    /// <summary>
    ///     In how many rounds in a row the listener of an exclusive queue must report its channel as not consuming
    ///     (<see cref="TransportConnectionState" /> other than Connected, read from the listener's public
    ///     <see cref="IReportConnectionState" />) before the supervisor declares its queue again and
    ///     restarts it. An exclusive queue belongs to Wolverine's listening connection, so the supervisor never looks for it
    ///     with a passive declare from its probe connection: the broker answers that with RESOURCE_LOCKED and logs a
    ///     channel error (AB#11783, AB#11853). A lost exclusive queue (its connection was lost, or it was deleted at the
    ///     broker) shows on the listener instead: Wolverine cannot consume from it again and keeps rebuilding its channel.
    ///     Two rounds keep a rebuild that succeeds within one round from causing a restart.
    /// </summary>
    internal const int LostListenerRounds = 2;

    /// <summary>
    ///     How often and how long apart a send is tried again while the broker or the connection is away. MassTransit 8.5.12
    ///     did the same in our configuration (nothing overrides it): <c>RabbitMqSendTransportContext.Send</c> runs the send
    ///     through <c>HostConfigurationRetryExtensions.Retry</c> with the host's send retry policy
    ///     <c>Exponential(1000, 3 s, 30 s, 3 s)</c> (<c>RabbitMqHostConfiguration</c> constructor) and the caller's
    ///     cancellation token; the event hub passes none unless the caller does. So a send waits for the broker for up to
    ///     1000 attempts (hours), and ends earlier only by the caller's token or an authentication failure.
    /// </summary>
    internal const int SendRetryAttempts = 1000;

    internal static readonly TimeSpan SendRetryMaximumPause = TimeSpan.FromSeconds(30);

    /// <summary>
    ///     How long the error queue of a per-instance endpoint (exclusive or not durable, named after the process) lives
    ///     unused (<c>x-expires</c>; it is declared again with every fault, which restarts the clock). It is not durable and
    ///     its exchange is auto-delete, so it disappears after the process without a cleanup. The error queues of
    ///     durable shared queues stay durable, as before.
    /// </summary>
    internal static readonly TimeSpan PerInstanceErrorQueueExpiry = TimeSpan.FromHours(24);

    /// <summary>
    ///     The pause before a message that could not run because the service is shutting down is handed back to the
    ///     broker (<see cref="ListenerShutdownException" />), so that a listener that still runs does not spin on it.
    /// </summary>
    internal static readonly TimeSpan ShutdownRequeuePause = TimeSpan.FromSeconds(1);

    /// <summary>
    ///     How long the stop of the whole Wolverine host waits for messages that are being handled (Wolverine's default).
    ///     While the host runs there is no limit (see <see cref="StopAgentAsync" />).
    /// </summary>
    internal static readonly TimeSpan HostDrainTimeout = TimeSpan.FromSeconds(30);

    /// <summary>
    ///     How long the stop of a Wolverine host may take after its endpoints were drained. The RabbitMQ client closes a
    ///     connection only when no handler of it runs any more, without a limit of its own.
    /// </summary>
    internal static readonly TimeSpan HostStopTimeout = TimeSpan.FromSeconds(15);

    /// <summary>
    ///     The pause after the first replacement of the Wolverine host because of a failed start whose listener was not
    ///     found (<see cref="ReplaceHostWithLostListenersAsync" />). It doubles with every further one, up to
    ///     <see cref="MaximumHostReplacementPause" />: a queue that fails for good must not disturb the others in every round.
    /// </summary>
    internal static readonly TimeSpan InitialHostReplacementPause = TimeSpan.FromMinutes(1);

    internal static readonly TimeSpan MaximumHostReplacementPause = TimeSpan.FromMinutes(30);

    /// <summary>
    ///     How long the next registration of a queue waits for the messages the stopped endpoint is still handling.
    ///     After that it starts beside them, as under MassTransit. Tests shorten it.
    /// </summary>
    internal TimeSpan EndpointStopTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    ///     How long a stopping listener stays open after the broker confirmed the end of its consumer (cancel-ok).
    ///     <para>
    ///         Why: messages of a queue are dispatched in parallel, so the cancel-ok can overtake a delivery that a dispatcher
    ///         took just before and that has not reached the receiver yet. When the listener closes in that moment, Wolverine
    ///         publishes a copy of the message and cannot acknowledge the original any more: the broker delivers both.
    ///     </para>
    ///     <para>
    ///         This is a reserve, not a proof. The way from the dispatcher to the receiver is a few synchronous calls
    ///         (microseconds; a pause of the whole process stops this wait as well), and neither Wolverine 7.4.2 nor
    ///         RabbitMQ.Client 7.2 tells through its public API whether a delivery is on it. Measured with stops aimed at
    ///         arriving messages: without this pause 14 of 500 messages of parallel endpoints ran twice, with it 0 of 6600 on
    ///         all kinds of endpoints (<c>QuickRedeployTests</c>).
    ///     </para>
    /// </summary>
    internal static readonly TimeSpan LastDeliveriesPause = TimeSpan.FromMilliseconds(50);

    private readonly IOptions<BrokerTransportOptions> _transportOptions;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger _logger;
    private readonly WolverineListenerRegistry _registry;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Lock _lock = new();
    private readonly List<ListenerRegistration> _registrations = [];
    private readonly ConcurrentDictionary<string, byte> _exchangesSeen = new();
    private readonly ConcurrentDictionary<Uri, byte> _preparedSenders = new();

    private IHost? _host;
    private IWolverineRuntime? _runtime;
    private RabbitMqTransport? _transport;
    private WolverineListenerTracker? _listeners;

    /// <summary>
    ///     Tells whether the connection of the listeners is lost (<see cref="IsListeningConnectionLostAsync" />). Like
    ///     <see cref="_listeners" /> it stays until the next host starts: the listeners of a host are stopped after
    ///     <see cref="_runtime" /> was cleared.
    /// </summary>
    private WolverineTransportHealthCheck? _connectionHealth;
    private CancellationTokenSource? _running;

    /// <summary>
    ///     Queues with a failed start on the current host whose listener was not found: it may consume again with the next
    ///     recovery of the connection. They are not started again on this host. Guarded by <see cref="_lock" />.
    /// </summary>
    private readonly HashSet<string> _lostListeners = [];
    private TimeSpan _hostReplacementPause = InitialHostReplacementPause;
    private long _nextHostReplacement;
    private int _hostReplacements;

    /// <summary>Used by the supervisor only.</summary>
    private readonly LostConnectionWatch _lostConnection = new();
    private int _connectionReplacements;

    /// <summary>
    ///     Cancelled by <see cref="StopAsync" /> before it waits for the gate: ends a start of the Wolverine host that is
    ///     still waiting for a broker that cannot be reached (Wolverine retries the broker 20 times, 5 s apart, and
    ///     ignores the token of its start), so that the stop does not wait behind it. Replaced by a new one after use.
    /// </summary>
    private CancellationTokenSource _stopSignal = new();
    private Task _loop = Task.CompletedTask;
    private volatile string? _brokerProblem;
    private volatile bool _stopping;

    public WolverineMessagingHost(IOptions<BrokerTransportOptions> transportOptions, ILoggerFactory loggerFactory,
        WolverineListenerRegistry registry, IServiceProvider services)
    {
        _transportOptions = transportOptions;
        _loggerFactory = loggerFactory;
        _registry = registry;
        _registry.Services = services;
        _logger = loggerFactory.CreateLogger<WolverineMessagingHost>();
    }

    public bool IsStarted => _running != null;

    /// <summary>The broker problem (unreachable, login refused) that stops the endpoints, or null.</summary>
    public string? BrokerProblem => _brokerProblem;

    /// <summary>The receive endpoints registered now and whether each of them receives (for the health check).</summary>
    public IReadOnlyList<(string Name, bool Running)> GetEndpointStates()
    {
        lock (_lock)
        {
            return _registrations.Where(r => r.IsCurrent)
                .Select(r => (r.Spec.QueueName, r.State == ListenerState.Running)).ToList();
        }
    }

    /// <summary>Why the events do not flow right now, or null when the broker is reachable and every endpoint receives.</summary>
    public string? Problem
    {
        get
        {
            string[] down;
            lock (_lock)
            {
                down = _registrations.Where(r => r.State != ListenerState.Running && r.IsCurrent)
                    .Select(r => r.Spec.QueueName).Order(StringComparer.Ordinal).ToArray();
            }

            var endpoints = down.Length == 0 || _running == null
                ? null
                : "Receive endpoints not running: " + string.Join(", ", down);
            return _brokerProblem is { } broker ? endpoints == null ? broker : broker + ". " + endpoints : endpoints;
        }
    }

    /// <summary>Starts Wolverine (to send) without starting the receive endpoints.</summary>
    private async Task EnsureHostAsync(CancellationToken cancellationToken)
    {
        if (_host != null)
        {
            return;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken,
            Volatile.Read(ref _stopSignal).Token);
        cancellationToken = linked.Token;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host != null)
            {
                return;
            }

            var factory = BrokerConnectionFactory.Create(_transportOptions.Value, "octo-eventhub-events");
            var listeners = new WolverineListenerTracker(_loggerFactory) { Enabled = TrackListeners };
            var host = new HostBuilder()
                .ConfigureServices(services =>
                {
                    services.AddSingleton<ILoggerFactory>(listeners);
                    services.AddSingleton(typeof(ILogger<>), typeof(Logger<>));
                })
                .UseWolverine(opts =>
                {
                    opts.Discovery.DisableConventionalDiscovery();
                    opts.ServiceName = "octo-eventhub";
                    // The default retry of a send is asynchronous and ends in "Discarding message": the caller would never
                    // hear that the message was lost. The synchronous one throws, and SendToExchangeAsync retries it.
                    opts.Durability.UseSyncRetryBlock = true;
                    // While the host runs, the channel of a stopped endpoint stays open until its handlers are done
                    // (StopAgentAsync). UseHostDrainTimeout sets the limit for the stop of the host. A limit here
                    // would also end the wait for a running handler (InlineReceiver.DrainAsync): its channel would close
                    // under it, and the broker would deliver its message again.
                    opts.Durability.DrainTimeout = Timeout.InfiniteTimeSpan;
                    // Every handler is a pre-built MessageHandler: there is no code to generate, so Roslyn is not needed.
                    opts.CodeGeneration.TypeLoadMode = JasperFx.CodeGeneration.TypeLoadMode.Static;
                    // A message that could not run because the service is shutting down goes back to the broker,
                    // however often: a counted requeue ends in Wolverine's error path, which drops it. The
                    // exception is thrown only while the hub stops, after a pause (EventListenerHandler), so the requeue
                    // ends with the stop of the listeners and cannot spin.
                    opts.OnException<ListenerShutdownException>().RequeueIndefinitely();
                    opts.UseRabbitMq(f =>
                    {
                        f.HostName = factory.HostName;
                        f.Port = factory.Port;
                        f.VirtualHost = factory.VirtualHost;
                        f.UserName = factory.UserName;
                        f.Password = factory.Password;
                        f.Ssl = factory.Ssl;
                        f.ClientProvidedName = factory.ClientProvidedName;
                        // The client restores only the connection, Wolverine alone rebuilds its listeners on it. With the
                        // client's own recovery a queue got its old consumer back first, and closing that one again could
                        // end the new connection; a lost exclusive queue failed the recovery, whose abort then waited
                        // for running handlers. Such a queue is declared again by Wolverine or RestartLostQueuesAsync.
                        f.TopologyRecoveryEnabled = false;
                    }).DisableSystemRequestReplyQueueDeclaration().DisableDeadLetterQueueing()
                        // A send returns when the broker took the message (as MassTransit's publish confirms did):
                        // without it a message published on a channel that just died is lost without an error.
                        .ConfigureChannelCreation(o =>
                        {
                            o.PublisherConfirmationsEnabled = true;
                            o.PublisherConfirmationTrackingEnabled = true;
                        });
                })
                .Build();

            // Wolverine's own start tries the broker 20 times, 5 s apart, and does not look at the token: the wait for it is
            // bounded here. A start that is cancelled is abandoned (and logged), its host ends in the background.
            var start = host.StartAsync(CancellationToken.None);
            try
            {
                await start.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                _logger.LogWarning(
                    "The start of the event host was cancelled while it waited for the broker at {Host}:{Port}; abandoning " +
                    "Wolverine's start of its broker connections (it ends in the background)",
                    factory.HostName, factory.Port);
                _ = AbandonStartAsync(host, start);
                throw;
            }
            catch
            {
                host.Dispose();
                throw;
            }

            // Before the runtime: a start that sees the runtime also needs the tracker of its listeners.
            _listeners = listeners;
            _runtime = host.Services.GetRequiredService<IWolverineRuntime>();
            _transport = _runtime.Options.Transports.GetOrCreate<RabbitMqTransport>();
            _connectionHealth = _transport.BuildHealthCheck(_runtime);
            _host = host;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>From now on a stop waits for running handlers only for <see cref="HostDrainTimeout" />.</summary>
    private static void UseHostDrainTimeout(IHost host) =>
        host.Services.GetRequiredService<IWolverineRuntime>().DurabilitySettings.DrainTimeout = HostDrainTimeout;

    /// <summary>
    ///     Stops and disposes a host. It returns after <see cref="HostStopTimeout" /> at the latest: a handler that does
    ///     not end must block neither the shutdown of the service nor the supervisor, which starts the next host.
    /// </summary>
    private async Task EndHostAsync(IHost host, CancellationToken cancellationToken)
    {
        var end = Task.Run(async () =>
        {
            try
            {
                await host.StopAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                host.Dispose();
            }
        }, CancellationToken.None);
        try
        {
            await end.WaitAsync(HostStopTimeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException) when (!end.IsCompleted)
        {
            _logger.LogWarning(
                "A handler still runs after the event host was stopped; the connections of the host close when it ends");
            _ = end.ContinueWith(t => _logger.LogDebug(t.Exception, "The abandoned stop of the event host failed"),
                CancellationToken.None, TaskContinuationOptions.OnlyOnFaulted, TaskScheduler.Default);
        }
    }

    /// <summary>
    ///     Takes the listeners from the registrations, to be stopped with the host they belong to. Call it with
    ///     <see cref="_lock" /> held.
    /// </summary>
    private List<ListeningAgent> TakeAgents()
    {
        List<ListeningAgent> agents = [];
        foreach (var registration in _registrations)
        {
            if (registration.Agent is { } agent)
            {
                agents.Add(agent);
                registration.Agent = null;
            }
        }

        return agents;
    }

    /// <summary>Stops the listeners and waits for their handlers, at most for <paramref name="limit" />.</summary>
    private async Task DrainAgentsAsync(IEnumerable<ListeningAgent> agents, TimeSpan limit)
    {
        try
        {
            await DrainAgentsAsync(agents).WaitAsync(limit).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            _logger.LogWarning("Handlers still run {Limit} after their receive endpoints were stopped; not waiting any longer",
                limit);
        }
    }

    private Task DrainAgentsAsync(IEnumerable<ListeningAgent> agents) =>
        Task.WhenAll(agents.Select(async agent =>
        {
            try
            {
                await EndConsumerAsync(agent.Listener, agent.Endpoint).ConfigureAwait(false);
                await agent.StopAndDrainAsync().ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                _logger.LogDebug(e, "Stopping the receive endpoint {Queue} with the event host failed", agent.Uri);
            }
        }));

    /// <summary>Ends a host whose start was abandoned: it is stopped, then disposed, without anyone waiting for it.</summary>
    private async Task AbandonStartAsync(IHost host, Task start)
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            UseHostDrainTimeout(host);
            await host.StopAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Stopping the abandoned event host failed");
        }

        try
        {
            await start.ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            // Nobody waits for it any more; it ends with the retries of its broker start or with its stop.
            _logger.LogDebug(e, "The abandoned start of the event host ended");
        }
        finally
        {
            host.Dispose();
        }
    }

    /// <summary>Starts Wolverine and every receive endpoint, and supervises them until <see cref="StopAsync" />.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        _stopping = false;
        try
        {
            await EnsureHostAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (IsBrokerFailure(e))
        {
            // Like the bus, which starts without the endpoints a refused login faulted: the supervisor starts the host
            // and the endpoints as soon as the broker accepts the login again.
            ReportBrokerFailure(e);
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_running != null)
            {
                return;
            }

            lock (_lock)
            {
                foreach (var spec in _registry.Specs.Where(s => _registrations.All(r => r.Spec != s)))
                {
                    // One gate per queue: two starts of one queue never run at the same time.
                    var gate = _registrations.FirstOrDefault(r => r.Spec.QueueName == spec.QueueName)?.Gate;
                    _registrations.Add(new ListenerRegistration(spec, gate));
                }
            }

            _running = new CancellationTokenSource();
            var token = _running.Token;
            _loop = Task.Run(() => SuperviseAsync(token), CancellationToken.None);
        }
        finally
        {
            _gate.Release();
        }

        await StartPendingAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        IHost? host;
        List<ListeningAgent> agents;
        _stopping = true;
        // A start that waits for an unreachable broker holds the gate: it ends first (see _stopSignal).
        await Interlocked.Exchange(ref _stopSignal, new CancellationTokenSource()).CancelAsync().ConfigureAwait(false);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            host = _host;
            if (host == null)
            {
                return;
            }

            _running?.Cancel();
            _running = null;
            try
            {
                await _loop.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // the loop ends with its token
            }

            _host = null;
            _runtime = null;
            _transport = null;
            lock (_lock)
            {
                agents = TakeAgents();
                _lostListeners.Clear();
                foreach (var registration in _registrations.Where(r => !r.Disposed))
                {
                    registration.State = ListenerState.Pending;
                }

                // Dynamic registrations are not restored by the next start; the callers register them again.
                _registrations.RemoveAll(r => r.IsDynamic);
                foreach (var registration in _registrations)
                {
                    registration.Superseded = false;
                }
            }

            _exchangesSeen.Clear();
            _preparedSenders.Clear();
        }
        finally
        {
            _gate.Release();
        }

        UseHostDrainTimeout(host);
        // The messages that are being handled are finished and acknowledged before the connections close. As in
        // Wolverine's own stop the drain timeout limits this wait, not the token.
        await DrainAgentsAsync(agents, HostDrainTimeout).ConfigureAwait(false);
        await EndHostAsync(host, cancellationToken.IsCancellationRequested ? CancellationToken.None : cancellationToken)
            .ConfigureAwait(false);
    }

    /// <summary>
    ///     True from the moment the service begins to shut down (<see cref="MarkStopping" />) or the hub stops, until the
    ///     next start. Only then is a handler failure caused by a disposed container handed back to the broker instead of
    ///     being retried and moved to the error queue.
    /// </summary>
    internal bool IsStopping => _stopping;

    /// <summary>The service host signalled its shutdown (ApplicationStopping): the hub is about to be stopped.</summary>
    internal void MarkStopping() => _stopping = true;

    /// <summary>Adds a receive endpoint at runtime. It starts at once when the host runs, else with the host.</summary>
    public ListenerRegistration Register(ListenerSpec spec)
    {
        ListenerRegistration registration;
        ListenerRegistration[] earlier;
        lock (_lock)
        {
            earlier = _registrations.Where(r => r.Spec.QueueName == spec.QueueName).ToArray();
            foreach (var other in earlier)
            {
                other.Superseded = true;
            }

            // An earlier registration of the same queue may still be stopping: the new one starts after it.
            registration = new ListenerRegistration(spec, earlier.FirstOrDefault()?.Gate) { IsDynamic = true };
            _registrations.Add(registration);
        }

        foreach (var other in earlier)
        {
            // It never starts any more, so nobody may wait for its start.
            other.Ready.TrySetResult();
        }

        if (_running != null)
        {
            _ = Task.Run(() => TryStartAsync(registration, CancellationToken.None));
        }

        return registration;
    }

    /// <summary>
    ///     Removes a receive endpoint: it takes no new message; the messages that are being handled are finished and
    ///     acknowledged. The token ends the wait of the caller, not the removal.
    /// </summary>
    public Task RemoveAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        registration.Disposed = true;
        return RemoveCoreAsync(registration).WaitAsync(cancellationToken);
    }

    private async Task RemoveCoreAsync(ListenerRegistration registration)
    {
        try
        {
            await StopListenerAsync(registration).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            // The broker may be away; the registration is gone and is not started again.
            _logger.LogDebug(e, "Stopping the receive endpoint {Queue} failed", registration.Spec.QueueName);
        }
        finally
        {
            // Only now: a registration of the same queue made meanwhile found the gate through this one.
            lock (_lock)
            {
                _registrations.Remove(registration);
            }
        }
    }

    public async Task WaitUntilReadyAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        await registration.Ready.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Sends a message to an exchange (for a topic exchange with a routing key). It returns when the broker took it. While
    ///     the broker is away or the connection recovers it tries again up to <see cref="SendRetryAttempts" /> times with a
    ///     growing pause (at most <see cref="SendRetryMaximumPause" />), as the publish of earlier versions did; the caller's
    ///     cancellation token ends it, a refused login is thrown at once.
    /// </summary>
    public async Task SendToExchangeAsync(string exchangeName, string exchangeType, string? routingKey,
        object message, CancellationToken cancellationToken)
    {
        var attempt = 0;
        var pause = TimeSpan.FromMilliseconds(500);
        while (true)
        {
            try
            {
                await SendToExchangeOnceAsync(exchangeName, exchangeType, routingKey, message, cancellationToken)
                    .ConfigureAwait(false);
                return;
            }
            catch (Exception e) when (e is not (OperationCanceledException or ArgumentException or NotSupportedException
                                          or RabbitMQ.Client.Exceptions.AuthenticationFailureException)
                                      && ++attempt < SendRetryAttempts
                                      && !cancellationToken.IsCancellationRequested)
            {
                _logger.LogDebug(e, "Sending to {Exchange} failed; trying again in {Pause}", exchangeName, pause);
                await Task.Delay(pause, cancellationToken).ConfigureAwait(false);
                pause = TimeSpan.FromTicks(Math.Min(pause.Ticks * 2, SendRetryMaximumPause.Ticks));
            }
        }
    }

    private async Task SendToExchangeOnceAsync(string exchangeName, string exchangeType, string? routingKey,
        object message, CancellationToken cancellationToken)
    {
        await EnsureHostAsync(cancellationToken).ConfigureAwait(false);
        var (runtime, transport) = Running();
        await EnsureExchangeAsync(exchangeName, exchangeType, cancellationToken).ConfigureAwait(false);

        RabbitMqEndpoint endpoint = string.IsNullOrEmpty(routingKey)
            ? transport.Exchanges[exchangeName]
            // The bus resolves a topic address from the transport's own topic cache, not from the exchange's: prepare that one.
            : transport.Topics[RabbitMqEndpointUri.Topic(exchangeName, routingKey)];
        PrepareSender(endpoint, runtime);
        var bus = _host!.Services.GetRequiredService<IMessageBus>();
        await bus.EndpointFor(endpoint.Uri).SendAsync(message).ConfigureAwait(false);
    }

    /// <summary>
    ///     Sends a message to a queue by its name, as MassTransit's <c>queue:</c> address did: the queue, its
    ///     same-named exchange and their binding are declared first, so a message sent before any consumer exists waits.
    /// </summary>
    public async Task SendToQueueAsync(string queueName, object message, CancellationToken cancellationToken)
    {
        await EnsureQueueAsync(queueName, cancellationToken).ConfigureAwait(false);
        await SendToExchangeAsync(queueName, "fanout", null, message, cancellationToken).ConfigureAwait(false);
    }

    private async Task EnsureQueueAsync(string queueName, CancellationToken cancellationToken)
    {
        var key = "queue:" + queueName;
        if (_exchangesSeen.ContainsKey(key))
        {
            return;
        }

        await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.QueueDeclareAsync(queueName, true, false, false, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.ExchangeDeclareAsync(queueName, "fanout", true, false, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.QueueBindAsync(queueName, queueName, string.Empty, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        _exchangesSeen[key] = 0;
    }

    private IConnection? _probeConnection;
    private readonly SemaphoreSlim _probeGate = new(1, 1);

    private int _exclusiveQueueProbes;
    private int _lostListenerRestarts;
    private int _supervisorRounds;
    private bool _endpointHealthFailing;

    /// <summary>How many passive declares of exclusive queues the probe connection sent so far (for the tests).</summary>
    internal int ExclusiveQueueProbes => Volatile.Read(ref _exclusiveQueueProbes);

    /// <summary>How many rounds of the supervisor reached the broker and looked for lost queues (for the tests).</summary>
    internal int SupervisorRounds => Volatile.Read(ref _supervisorRounds);

    /// <summary>How many receive endpoints the supervisor restarted because their listener stopped consuming (for the tests).</summary>
    internal int LostListenerRestarts => Volatile.Read(ref _lostListenerRestarts);

    /// <summary>How often the Wolverine host was replaced because the listener of a failed start was not found (for the tests).</summary>
    internal int HostReplacements => Volatile.Read(ref _hostReplacements);

    /// <summary>How often the Wolverine host was replaced because its listening connection stayed dead (for the tests).</summary>
    internal int ConnectionReplacements => Volatile.Read(ref _connectionReplacements);

    /// <summary>
    ///     A test sets it to false before the start: the listener of a failed start is then not found, as after an upgrade of
    ///     Wolverine that logs differently (<see cref="WolverineListenerTracker" />).
    /// </summary>
    internal bool TrackListeners { get; set; } = true;

    /// <summary>Runs inside every read of the endpoint health; a test sets it to throw to force the fallback probe.</summary>
    internal Action? BeforeEndpointHealthRead { get; set; }

    /// <summary>
    ///     The supervisor's round probe: reuses one connection of its own for every round instead of a login per round. An
    ///     open connection is checked with a channel (a round trip); a closed or broken one is dropped and opened again,
    ///     which is the login probe. Throws the failure of the login or the connection.
    /// </summary>
    private async Task ProbeBrokerAsync(CancellationToken cancellationToken)
    {
        await _probeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_probeConnection is { IsOpen: true })
            {
                try
                {
                    await using var channel = await _probeConnection.CreateChannelAsync(cancellationToken: cancellationToken)
                        .ConfigureAwait(false);
                    return;
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    _logger.LogDebug(e, "The probe connection no longer answers; opening it again");
                }
            }

            await DropProbeConnectionAsync().ConfigureAwait(false);
            _probeConnection = await OpenProbeConnectionAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _probeGate.Release();
        }
    }

    /// <summary>Opens the probe connection (call with the probe gate held).</summary>
    private Task<IConnection> OpenProbeConnectionAsync(CancellationToken cancellationToken) =>
        CreateConnectionAsync(cancellationToken);

    /// <summary>Call with the probe gate held.</summary>
    private async Task DropProbeConnectionAsync()
    {
        var old = _probeConnection;
        _probeConnection = null;
        if (old != null)
        {
            try
            {
                await old.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                _logger.LogDebug(e, "Closing the probe connection failed");
            }
        }
    }

    /// <summary>The number of ready messages in a queue, or null when it cannot be read (a passive declare).</summary>
    public async Task<uint?> GetPendingMessageCountAsync(string queueName, CancellationToken cancellationToken)
    {
        await _probeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_probeConnection is not { IsOpen: true })
            {
                _probeConnection = await OpenProbeConnectionAsync(cancellationToken).ConfigureAwait(false);
            }

            await using var channel = await _probeConnection.CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            var declareOk = await channel.QueueDeclarePassiveAsync(queueName, cancellationToken).ConfigureAwait(false);
            return declareOk.MessageCount;
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            _logger.LogDebug(e, "Could not read the message count of {Queue}", queueName);
            return null;
        }
        finally
        {
            _probeGate.Release();
        }
    }

    private (IWolverineRuntime, RabbitMqTransport) Running()
    {
        var runtime = _runtime;
        var transport = _transport;
        if (runtime == null || transport == null)
        {
            throw new InvalidOperationException("The event hub is not started: start it with IEventHubControl.StartAsync.");
        }

        return (runtime, transport);
    }

    private void PrepareSender(RabbitMqEndpoint endpoint, IWolverineRuntime runtime)
    {
        // A RabbitMQ endpoint is inline from the start, so the mode says nothing about whether it was prepared.
        lock (_preparedSenders)
        {
            if (_preparedSenders.ContainsKey(endpoint.Uri))
            {
                return;
            }

            endpoint.IsExternallyOwned = true;
            endpoint.UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization());
            // The interop sets the endpoint's serializer when the mapper is built. A sender endpoint created at runtime
            // builds it only with its sending agent, after the first envelope took the default JSON serializer; build it
            // now and keep it, so the first message already carries the MassTransit envelope.
            endpoint.EnvelopeMapper = new PersistentEnvelopeMapper(endpoint.BuildMapper(runtime));
            _preparedSenders[endpoint.Uri] = 0;
        }
    }

    private async Task EnsureExchangeAsync(string exchangeName, string exchangeType, CancellationToken cancellationToken)
    {
        if (_exchangesSeen.ContainsKey(exchangeName))
        {
            return;
        }

        await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.ExchangeDeclareAsync(exchangeName, exchangeType, durable: true, autoDelete: false,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        _exchangesSeen[exchangeName] = 0;
    }

    private int _refusedLogins;

    /// <summary>
    ///     How many logins this host's own connections (supervisor probe, topology, send) were refused so far. Wolverine's
    ///     own connections are not counted, so a test can tell the logins of this supervisor from all others.
    /// </summary>
    internal int RefusedLogins => Volatile.Read(ref _refusedLogins);

    private async Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken)
    {
        var factory = BrokerConnectionFactory.Create(_transportOptions.Value, "octo-eventhub-topology");
        try
        {
            return await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (IsLoginRefused(e))
        {
            Interlocked.Increment(ref _refusedLogins);
            throw;
        }
    }

    private async Task StartPendingAsync(CancellationToken cancellationToken)
    {
        ListenerRegistration[] pending;
        lock (_lock)
        {
            pending = _registrations.Where(r => r.State != ListenerState.Running && r.IsCurrent).ToArray();
        }

        foreach (var registration in pending)
        {
            await TryStartAsync(registration, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task TryStartAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        await registration.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        ListeningAgent? agent = null;
        IWolverineRuntime? runtime = null;
        // The listener of this start may exist and nobody holds it (see WolverineListenerTracker).
        var listenerLeft = false;
        try
        {
            runtime = _runtime;
            if (!registration.IsCurrent || registration.State == ListenerState.Running || runtime == null)
            {
                return;
            }

            lock (_lock)
            {
                if (_lostListeners.Contains(registration.Spec.QueueName))
                {
                    // Every further start on this host could leave one more consumer: it waits for the next host.
                    registration.State = ListenerState.Faulted;
                    return;
                }
            }

            await DeclareTopologyAsync(registration.Spec, cancellationToken).ConfigureAwait(false);
            // Registered again without a stop: the last registration takes the queue over.
            foreach (var other in TakeAgentsOfTheSameQueue(registration))
            {
                await StopAgentAsync(other, registration.Spec.QueueName).ConfigureAwait(false);
            }

            var endpoint = BuildEndpoint(registration);
            if (registration.Spec.Exclusive)
            {
                // Wolverine declares an exclusive queue and its bindings on the connection it consumes on (RabbitMQ binds
                // an exclusive queue only on the connection that declared it); SetupAsync is its public way to do so.
                await endpoint.SetupAsync(_loggerFactory.CreateLogger<WolverineMessagingHost>()).ConfigureAwait(false);
            }

            // Every registration gets a listening agent of its own. Wolverine's endpoint collection keeps one agent per
            // queue and starts it again, and that agent calls the handler it cached with the first message, whatever is
            // registered later. An agent of its own also starts while the one before still finishes a message.
            endpoint.Compile(runtime);
            // Before the listener exists: this opens a channel, and its failure leaves nothing behind.
            await endpoint.InitializeAsync(_loggerFactory.CreateLogger<WolverineMessagingHost>()).ConfigureAwait(false);
            agent = new ListeningAgent(endpoint, (WolverineRuntime)runtime);
            listenerLeft = true;
            await agent.StartAsync().ConfigureAwait(false);
            listenerLeft = agent.Listener == null;
            if (agent.Listener is { } listener)
            {
                _listeners?.Accept(listener);
            }

            var recovered = false;
            lock (_lock)
            {
                if (ReferenceEquals(_runtime, runtime))
                {
                    recovered = registration.State == ListenerState.Faulted;
                    registration.Agent = agent;
                    // Together with the agent: a stop of the host that takes the agent also resets the state.
                    registration.State = ListenerState.Running;
                    registration.NotConsumingRounds = 0;
                    agent = null;
                }
            }

            if (agent != null)
            {
                // The host was stopped meanwhile; the registration starts with the next one.
                return;
            }

            if (recovered)
            {
                _logger.LogInformation("Receive endpoint recovered: {Queue}", registration.Spec.QueueName);
            }

            registration.Ready.TrySetResult();
        }
        catch (Exception e) when (e is not OperationCanceledException || !cancellationToken.IsCancellationRequested)
        {
            if (registration.State != ListenerState.Faulted)
            {
                _logger.LogError(e, "Receive endpoint faulted: {Queue}", registration.Spec.QueueName);
            }

            registration.State = ListenerState.Faulted;
        }
        finally
        {
            if (agent != null)
            {
                await DisposeAgentAsync(agent, registration.Spec.QueueName).ConfigureAwait(false);
            }

            if (listenerLeft && agent != null)
            {
                await DisposeLeftoverListenersAsync(agent.Uri, registration.Spec.QueueName, runtime).ConfigureAwait(false);
            }

            registration.Gate.Release();
        }
    }

    /// <summary>
    ///     Disposes the listener a failed start left behind: with the next recovery of the connection it would consume
    ///     beside the next one, with the handler of this registration. When it is not found, the queue is not started again
    ///     on this host, and the supervisor replaces the host. Call it with the gate of the queue held.
    /// </summary>
    private async Task DisposeLeftoverListenersAsync(Uri uri, string queueName, IWolverineRuntime? runtime)
    {
        var tracker = _listeners;
        var leftovers = tracker?.TakeLeftovers(uri) ?? [];
        foreach (var listener in leftovers)
        {
            try
            {
                // Disposing takes it from the monitor of the connection first; closing its channel can wait for a handler.
                await listener.DisposeAsync().AsTask().WaitAsync(EndpointStopTimeout).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                _logger.LogDebug(e, "Disposing the listener of the failed start of {Queue} failed", queueName);
            }
            finally
            {
                tracker!.Ended(listener);
            }
        }

        if (leftovers.Count > 0)
        {
            return;
        }

        lock (_lock)
        {
            // A host that ended meanwhile took its listeners with it.
            if (!ReferenceEquals(_runtime, runtime) || !_lostListeners.Add(queueName))
            {
                return;
            }
        }

        _logger.LogWarning(
            "The listener of the failed start of {Queue} was not found and may consume again; the queue starts again with the " +
            "next event host. Check WolverineListenerTracker against the version of Wolverine", queueName);
    }

    private List<ListeningAgent> TakeAgentsOfTheSameQueue(ListenerRegistration registration)
    {
        List<ListeningAgent> agents = [];
        lock (_lock)
        {
            foreach (var other in _registrations.Where(r =>
                         r != registration && r.Agent != null && r.Spec.QueueName == registration.Spec.QueueName))
            {
                agents.Add(other.Agent!);
                other.Agent = null;
            }
        }

        return agents;
    }

    private RabbitMqQueue BuildEndpoint(ListenerRegistration registration)
    {
        var (runtime, transport) = Running();
        var spec = registration.Spec;
        var queue = transport.Queues[spec.QueueName];
        queue.IsDurable = spec.Durable;
        queue.AutoDelete = spec.AutoDelete;
        queue.IsExclusive = spec.Exclusive;
        // An exclusive queue is declared by Wolverine (SetupAsync), every other queue by DeclareTopologyAsync.
        queue.IsExternallyOwned = !spec.Exclusive;
        queue.IsListener = true;
        if (spec.Exclusive)
        {
            if (spec.ExpiresAfter is { } expires)
            {
                queue.Arguments["x-expires"] = (long)expires.TotalMilliseconds;
            }

            if (spec.DeclareQueueExchange)
            {
                // Declared (and bound to the exchanges of the message) by DeclareTopologyAsync.
                transport.Exchanges[spec.QueueName].IsExternallyOwned = true;
                queue.BindExchange(spec.QueueName, string.Empty);
            }
            else
            {
                foreach (var binding in spec.Bindings)
                {
                    transport.Exchanges[binding.ExchangeName].IsExternallyOwned = true;
                    queue.BindExchange(binding.ExchangeName, binding.RoutingKey);
                }
            }
        }

        // Built anew with every registration, so that no message type of an earlier one stays.
        var mapper = new RabbitMqEnvelopeMapper(queue, runtime);
        mapper.InteropWithMassTransit(i => i.UseSystemTextJsonForSerialization());
        if (spec.AdditionalHandlers.Count == 0)
        {
            mapper.ReceivesMessage(spec.MessageType);
        }
        else
        {
            // Several message types on one queue: the mapper names the type of each message from the envelope.
            var typeReader = new MassTransitMessageTypeReader(spec.AllHandlers.Select(h => h.MessageType));
            mapper.MapIncomingProperty(x => x.MessageType!, (envelope, _) =>
            {
                if (envelope.Data is { } data && typeReader.Read(data) is { } name)
                {
                    envelope.MessageType = name;
                }
            });
        }

        // A message that is handed back is published again through the mapper of its queue.
        queue.EnvelopeMapper = new PersistentEnvelopeMapper(mapper);

        // Set with every registration, so that no value of an earlier one stays. The endpoint is inline: a message is handled
        // inside the delivery of the channel, so the dispatch concurrency of the channel decides how many run at once
        // (Wolverine's MaxDegreeOfParallelism has no effect here).
        // The broker pushes no more messages than are handled at once: a message that waits in this process behind a long
        // run would be out of reach of the next registration of the queue until that run ends.
        var limit = ConsumptionLimit.For(spec.PrefetchCount, spec.ConcurrentMessageLimit, Environment.ProcessorCount);
        queue.PreFetchCount = limit;
        queue.ConsumerDispatchConcurrency = limit;
        // Off while the listener runs. After a lost connection Wolverine stops and rebuilds its listeners one after the other,
        // and on a recovered channel no cancel-ok reaches the consumer: with DrainTimeout infinite the wait for it would
        // never end, and every queue behind would stay without a consumer. Only our own stop waits (CancelAndWaitAsync).
        queue.DrainWaitForPrefetch = false;

        foreach (var messageHandler in spec.AllHandlers)
        {
            var handler = (IMessageHandler)Activator.CreateInstance(
                typeof(EventListenerHandler<>).MakeGenericType(messageHandler.MessageType),
                spec.QueueName, messageHandler.Handler,
                (Func<object, Exception, Task>)((message, _) => MoveToErrorQueueAsync(spec, message)),
                _loggerFactory.CreateLogger(typeof(EventListenerHandler<>).Name), null,
                (Func<bool>)(() => _stopping), ShutdownRequeuePause)!;
            queue.RegisterStickyMessageHandler(messageHandler.MessageType, handler);
            // Wolverine learns the message types of a queue only when the queue is compiled, once per host. A message of a
            // type it does not know is acknowledged without being handled.
            runtime.RegisterMessageType(messageHandler.MessageType);
        }

        // Wolverine gives every message of a queue with a message type that type (an envelope rule); a queue with several
        // message types names each from its envelope instead (see the mapper above).
        queue.MessageType = spec.AdditionalHandlers.Count == 0 ? spec.MessageType : null;
        return queue;
    }

    /// <summary>
    ///     The error queue exists after the first fault, as MassTransit declares it when it moves a message there. For a
    ///     durable shared queue it is durable, as before. For a per-instance queue (<see cref="IsPerInstance" />) it is not
    ///     durable, expires after <see cref="PerInstanceErrorQueueExpiry" /> unused, and its exchange is auto-delete, so
    ///     nothing of it outlives the process for long; it is declared again with every fault.
    /// </summary>
    private async Task EnsureErrorQueueAsync(ListenerSpec spec, CancellationToken cancellationToken)
    {
        var errorQueue = MessageNaming.GetErrorQueueName(spec.QueueName);
        var perInstance = IsPerInstance(spec);
        var key = "error:" + errorQueue;
        if (!perInstance && _exchangesSeen.ContainsKey(key))
        {
            return;
        }

        await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        var (durable, autoDeleteExchange, arguments) = ErrorQueueTopology(spec);
        try
        {
            await channel.ExchangeDeclareAsync(errorQueue, "fanout", durable, autoDeleteExchange,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            await channel.QueueDeclareAsync(errorQueue, durable, false, false, arguments,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            await channel.QueueBindAsync(errorQueue, errorQueue, string.Empty, cancellationToken: cancellationToken)
                .ConfigureAwait(false);
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException e) when (perInstance &&
                                                                                  e.ShutdownReason?.ReplyCode == 406)
        {
            // An error queue of this name was declared durable by an earlier version: the message goes there.
            _logger.LogDebug(e, "The error queue {Queue} exists with other flags; using it", errorQueue);
        }

        // The send of the message must not declare the exchange again (durable): it exists now.
        _exchangesSeen[errorQueue] = 0;
        _exchangesSeen[key] = 0;
    }

    /// <summary>
    ///     A queue of one process: exclusive (the service queue of the instance, a topic consumer) or not durable. Its error
    ///     queue must not outlive it.
    /// </summary>
    internal static bool IsPerInstance(ListenerSpec spec) => spec.Exclusive || !spec.Durable;

    /// <summary>Durability, auto-delete of the exchange and arguments of the error queue of <paramref name="spec" />.</summary>
    internal static (bool Durable, bool AutoDeleteExchange, IDictionary<string, object?>? Arguments) ErrorQueueTopology(
        ListenerSpec spec) =>
        IsPerInstance(spec)
            ? (false, true,
                new Dictionary<string, object?> { ["x-expires"] = (long)PerInstanceErrorQueueExpiry.TotalMilliseconds })
            : (true, false, null);

    private async Task MoveToErrorQueueAsync(ListenerSpec spec, object message)
    {
        await EnsureErrorQueueAsync(spec, CancellationToken.None).ConfigureAwait(false);
        await SendToExchangeAsync(MessageNaming.GetErrorQueueName(spec.QueueName), "fanout", null, message,
            CancellationToken.None).ConfigureAwait(false);
    }

    private async Task StopListenerAsync(ListenerRegistration registration)
    {
        await registration.Gate.WaitAsync().ConfigureAwait(false);
        try
        {
            ListeningAgent? agent;
            lock (_lock)
            {
                agent = registration.Agent;
                registration.Agent = null;
            }

            if (agent != null)
            {
                await StopAgentAsync(agent, registration.Spec.QueueName).ConfigureAwait(false);
            }

            registration.State = ListenerState.Pending;
        }
        finally
        {
            registration.Gate.Release();
        }
    }

    /// <summary>
    ///     Stops a listener: the broker pushes no new message to it, and one that is already on its way is still handled
    ///     (<see cref="EndConsumerAsync" />). Returns when the messages that are being handled are done, at the latest after
    ///     <see cref="EndpointStopTimeout" />. A handler that runs longer keeps its open channel and is
    ///     acknowledged on it when it ends: closing the channel would deliver its message again, and the RabbitMQ client
    ///     would block the listening connection, and with it every queue of this process, until the handler returns.
    /// </summary>
    private async Task StopAgentAsync(ListeningAgent agent, string queueName)
    {
        var listener = agent.Listener;
        var stop = DisposeAgentAsync(agent, queueName);
        _ = AbandonLostChannelAsync(listener, stop, queueName);
        try
        {
            await stop.WaitAsync(EndpointStopTimeout).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // A broker that did not answer may still push a message when it wakes up: it is handed back, not handled.
            agent.LatchReceiver();
            _logger.LogWarning(
                "The stopped receive endpoint {Queue} is still handling messages after {Timeout}; they are finished in the " +
                "background, beside the next registration of the queue", queueName, EndpointStopTimeout);
        }
    }

    private async Task DisposeAgentAsync(ListeningAgent agent, string queueName)
    {
        var listener = agent.Listener;
        try
        {
            await EndConsumerAsync(listener, agent.Endpoint).ConfigureAwait(false);
            await agent.StopAndDrainAsync().ConfigureAwait(false);
            await agent.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Stopping the listener of {Queue} failed", queueName);
        }
        finally
        {
            if (listener != null)
            {
                _listeners?.Ended(listener);
            }
        }
    }

    /// <summary>
    ///     How long a stop waits for a listener that is not connected while its connection is open. Either Wolverine is just
    ///     rebuilding it, or nothing happens any more (its rebuild fails again and again, or it was asked to stop before
    ///     the client told it about the loss); the two look the same from here. The limit does not have to be longer than a
    ///     rebuild: when it runs out, the listener is drained and disposed without a cancel that waits for its answer, and from
    ///     then on, also while the drain waits for a running handler, <see cref="WolverineListenerTracker.Ended" /> cancels a
    ///     consumer the rebuild still brings up.
    /// </summary>
    private static readonly TimeSpan RebuildLimit = TimeSpan.FromSeconds(1);

    private readonly Lock _drainWaitLock = new();

    /// <summary>
    ///     Cancels the consumer of a listener and waits until the last message the broker pushed to it is being handled.
    ///     Only then may the listener be stopped: a stopped one hands a message that still arrives back as a published copy,
    ///     and when its channel closes before the original is acknowledged, the broker delivers the original as well.
    ///     <para>
    ///         No message waits in this process behind a running one (<see cref="ConsumptionLimit" />), so the old handler
    ///         starts nothing more than what was on its way. The wait ends when the channel is lost, and the client gives up
    ///         on a broker that does not answer after 20 s. Behind a handler that occupies the whole endpoint it lasts as
    ///         long as that handler, like the stop that follows. The callers limit both together.
    ///     </para>
    ///     <para>
    ///         Wolverine can rebuild the listener during the stop: after a lost connection, one listener after the other, and
    ///         once more when a handler held since the loss ends, because the client tells the channels behind it only
    ///         then. The rebuild closes the channel that was asked, so its answer never comes, and the listener consumes
    ///         again on the new one. Then it is stopped again there.
    ///     </para>
    /// </summary>
    private async Task EndConsumerAsync(IListener? listener, Endpoint endpoint)
    {
        if (listener == null)
        {
            return;
        }

        // Those of the host of this listener: a stop can outlast it.
        var listeners = _listeners;
        var connectionHealth = _connectionHealth;
        try
        {
            while (!await TryEndConsumerAsync(listener, endpoint, listeners, connectionHealth).ConfigureAwait(false))
            {
                _logger.LogDebug("The listener of {Queue} was rebuilt while it was stopped; stopping it again", endpoint.Uri);
            }
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Ending the consumer of {Queue} failed", endpoint.Uri);
        }
    }

    /// <summary>The end of the wait for a listener that does not consume (<see cref="WaitForRebuildAsync" />).</summary>
    private enum RebuildWait
    {
        ConsumesAgain,
        ConnectionLost,
        LimitReached
    }

    /// <summary>False: the listener was rebuilt meanwhile and consumes again.</summary>
    private async Task<bool> TryEndConsumerAsync(IListener listener, Endpoint endpoint, WolverineListenerTracker? listeners,
        WolverineTransportHealthCheck? connectionHealth)
    {
        var rebuilt = listeners?.NextChannel(listener) ?? Task.Delay(Timeout.Infinite);
        if (!IsConsuming(listener))
        {
            switch (await WaitForRebuildAsync(listener, connectionHealth).ConfigureAwait(false))
            {
                case RebuildWait.ConsumesAgain:
                    return false;
                case RebuildWait.LimitReached:
                    // No cancel that waits for its answer: the new channel can be open already, without a consumer that the
                    // answer could reach, and no further channel would end the wait. The drain that follows still
                    // waits for a running handler before the channel is closed. The watch starts before it: a consumer that
                    // comes back during that wait would hand every message back as a copy, again and again.
                    _logger.LogDebug("The listener of {Queue} did not consume again within {Limit}; ending it as it is",
                        endpoint.Uri, RebuildLimit);
                    listeners?.Ended(listener, () => CancelAndWaitAsync(listener, endpoint));
                    return true;
            }
        }

        // Only a new channel ends the wait early, never a look at the connection state of the listener, which can be wrong
        // (AbandonLostChannelAsync): the stop that follows would send a second cancel, and only one of the two gets its
        // answer.
        var cancel = CancelConsumerAsync(listener, endpoint);
        if (await Task.WhenAny(cancel, rebuilt).ConfigureAwait(false) == cancel)
        {
            await Task.Delay(LastDeliveriesPause).ConfigureAwait(false);
        }

        if (!rebuilt.IsCompleted && IsConsuming(listener))
        {
            return true;
        }

        var wait = await WaitForRebuildAsync(listener, connectionHealth).ConfigureAwait(false);
        if (wait == RebuildWait.LimitReached)
        {
            listeners?.Ended(listener, () => CancelAndWaitAsync(listener, endpoint));
        }

        return wait != RebuildWait.ConsumesAgain;
    }

    private async Task CancelConsumerAsync(IListener listener, Endpoint endpoint)
    {
        try
        {
            await CancelAndWaitAsync(listener, endpoint).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Cancelling the consumer of {Queue} failed", endpoint.Uri);
        }
    }

    /// <summary>
    ///     Cancels the consumer and waits for the cancel-ok, because <see cref="RabbitMqQueue.DrainWaitForPrefetch" /> is on
    ///     during the call; Wolverine reads it before the call returns its task. It is off again right then, not after
    ///     the wait: Wolverine stops a listener itself when it rebuilds it after a lost connection, and with the switch on
    ///     it would wait without a limit for an answer that does not come, and all listeners behind with it.
    /// </summary>
    private async Task CancelAndWaitAsync(IListener listener, Endpoint endpoint)
    {
        ValueTask stop;
        // Two stops of a queue can overlap (one that still waits for its handler, and that of the next registration).
        lock (_drainWaitLock)
        {
            SetDrainWait(endpoint, true);
            try
            {
                stop = listener.StopAsync();
            }
            finally
            {
                SetDrainWait(endpoint, false);
            }
        }

        await stop.ConfigureAwait(false);
    }

    private static void SetDrainWait(Endpoint endpoint, bool wait)
    {
        if (endpoint is RabbitMqQueue queue)
        {
            queue.DrainWaitForPrefetch = wait;
        }
    }

    /// <summary>Wolverine reports a listener as connected only when its rebuild is through and it consumes.</summary>
    private static bool IsConsuming(IListener listener) =>
        listener is not IReportConnectionState state || state.ConnectionState == TransportConnectionState.Connected;

    /// <summary>
    ///     Waits for a rebuild that is under way (<see cref="RebuildLimit" />). On a lost connection there is none, and the
    ///     stop must not take longer: a host whose login was refused has to end before its client tries the login again.
    /// </summary>
    private static async Task<RebuildWait> WaitForRebuildAsync(IListener listener,
        WolverineTransportHealthCheck? connectionHealth)
    {
        var end = Environment.TickCount64 + (long)RebuildLimit.TotalMilliseconds;
        while (!IsConsuming(listener))
        {
            if (connectionHealth != null && await IsListeningConnectionLostAsync(connectionHealth).ConfigureAwait(false))
            {
                return RebuildWait.ConnectionLost;
            }

            if (Environment.TickCount64 >= end)
            {
                return RebuildWait.LimitReached;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(20)).ConfigureAwait(false);
        }

        return RebuildWait.ConsumesAgain;
    }

    /// <summary>
    ///     A stopped listener that still waits for a handler must not come back: when its connection recovers, Wolverine
    ///     rebuilds every listener that is not disposed, and this one would consume beside the current one and hand
    ///     every message back. When the connection is lost there is nothing left to acknowledge on it, so it is disposed
    ///     before the client recovers the connection (5 s after the loss).
    ///     <para>
    ///         The state of the connection decides, not that of the listener. The client reports the loss to the channels of a
    ///         connection one after the other, and a handler that still runs on one of them holds up the others. When it
    ///         ends, they are told about a loss they recovered from long ago, and Wolverine 7.4.2 reports them as not
    ///         connected from then on. Disposing such a listener would close the channel under its handler, and the broker
    ///         would deliver the message again.
    ///     </para>
    /// </summary>
    private async Task AbandonLostChannelAsync(IListener? listener, Task stop, string queueName)
    {
        if (listener == null || _runtime is not { } runtime || _transport is not { } transport)
        {
            return;
        }

        var health = transport.BuildHealthCheck(runtime);
        while (!stop.IsCompleted)
        {
            await Task.WhenAny(stop, Task.Delay(TimeSpan.FromSeconds(1))).ConfigureAwait(false);
            if (!stop.IsCompleted && await IsListeningConnectionLostAsync(health).ConfigureAwait(false))
            {
                try
                {
                    await listener.DisposeAsync().ConfigureAwait(false);
                    _listeners?.Ended(listener);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    _logger.LogDebug(e, "Disposing the lost listener of {Queue} failed", queueName);
                }

                return;
            }
        }
    }

    /// <summary>
    ///     Wolverine's public health check of the transport names the state of the listening connection under this key. Check it on
    ///     an upgrade: without it a stopped listener comes back after a lost connection (<c>EndpointRecoveryTests</c> fails).
    /// </summary>
    private const string ListeningConnectionAlive = "ListeningConnectionAlive";

    private static async Task<bool> IsListeningConnectionLostAsync(WolverineTransportHealthCheck health)
    {
        var result = await health.CheckHealthAsync().ConfigureAwait(false);
        return result.Data is { } data && data.TryGetValue(ListeningConnectionAlive, out var alive) && alive is false;
    }

    /// <summary>Declares the queue, its exchanges and bindings (an exclusive queue on the connection Wolverine consumes on).</summary>
    private async Task DeclareTopologyAsync(ListenerSpec spec, CancellationToken cancellationToken)
    {
        await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        // MassTransit declares the exchange of a queue with the durability of the queue, and deletes it with the queue
        // when the queue is not durable (temporary endpoints).
        if (spec.DeclareQueueExchange)
        {
            await channel.ExchangeDeclareAsync(spec.QueueName, "fanout", spec.Durable,
                spec.AutoDelete || spec.Exclusive, cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        foreach (var binding in spec.Bindings)
        {
            await channel.ExchangeDeclareAsync(binding.ExchangeName, binding.ExchangeType, true, false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            if (spec.DeclareQueueExchange)
            {
                // As MassTransit binds it: the exchange of the message type (or the topic exchange) to the exchange of
                // the queue, which is bound to the queue.
                await channel.ExchangeBindAsync(spec.QueueName, binding.ExchangeName, binding.RoutingKey,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
        }

        if (spec.Exclusive)
        {
            // Declared by Wolverine on its listening connection when the endpoint starts.
            return;
        }

        await DeclareQueueAndBindingsAsync(channel, spec, cancellationToken).ConfigureAwait(false);
    }

    private static async Task DeclareQueueAndBindingsAsync(IChannel channel, ListenerSpec spec,
        CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(spec.QueueName, spec.Durable, spec.Exclusive, spec.AutoDelete,
            QueueArguments(spec), cancellationToken: cancellationToken).ConfigureAwait(false);
        if (spec.DeclareQueueExchange)
        {
            await channel.QueueBindAsync(spec.QueueName, spec.QueueName, string.Empty,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        if (!spec.DeclareQueueExchange)
        {
            foreach (var binding in spec.Bindings)
            {
                await channel.QueueBindAsync(spec.QueueName, binding.ExchangeName, binding.RoutingKey,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static Dictionary<string, object?>? QueueArguments(ListenerSpec spec) =>
        spec.ExpiresAfter is { } expires
            ? new Dictionary<string, object?> { ["x-expires"] = (long)expires.TotalMilliseconds }
            : null;

    private async Task SuperviseAsync(CancellationToken cancellationToken)
    {
        var roundPause = _transportOptions.Value.SupervisorPause;
        var pause = roundPause;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(pause, cancellationToken).ConfigureAwait(false);
                try
                {
                    await ProbeBrokerAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    ReportBrokerFailure(e);
                    _lostConnection.Reset();
                    // A refused login: Wolverine would try its connections again and again with it, one probe per round.
                    // An unreachable broker: the connections of this host recover by themselves, and Wolverine rebuilds its
                    // consumers on them, next to the ones a restart declares (every queue then has a consumer that receives
                    // and forgets). The host ends with the first failed round, so that nothing of it can recover; the next
                    // round that reaches the broker starts a new one.
                    await FaultHostAsync(IsLoginRefused(e) ? HostEnd.LoginRefused : HostEnd.BrokerNotReachable,
                        cancellationToken).ConfigureAwait(false);

                    pause = IsLoginRefused(e) ? LoginRefusedPause : Next(pause);
                    continue;
                }

                var connectionLost = await IsConnectionOfTheHostLostAsync().ConfigureAwait(false);
                await ReplaceHostWithDeadConnectionAsync(connectionLost, cancellationToken).ConfigureAwait(false);
                await ReplaceHostWithLostListenersAsync(cancellationToken).ConfigureAwait(false);
                if (_host == null)
                {
                    await EnsureHostAsync(cancellationToken).ConfigureAwait(false);
                }

                _brokerProblem = null;
                await RestartLostQueuesAsync(connectionLost, cancellationToken).ConfigureAwait(false);
                await StartPendingAsync(cancellationToken).ConfigureAwait(false);
                Interlocked.Increment(ref _supervisorRounds);
                pause = Problem == null ? roundPause : Next(pause);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e) when (IsBrokerFailure(e))
            {
                ReportBrokerFailure(e);
                pause = Next(pause);
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Supervising the event endpoints failed; trying again");
                pause = Next(pause);
            }
        }
    }

    private async Task<bool> IsConnectionOfTheHostLostAsync() =>
        _host != null && _connectionHealth is { } health &&
        await IsListeningConnectionLostAsync(health).ConfigureAwait(false);

    /// <summary>
    ///     Ends the Wolverine host when its listening connection stays dead although this round reached the broker
    ///     (<see cref="LostConnectionWatch" />). The same round starts the next host with all endpoints. A handler that
    ///     still runs is not cancelled and is waited for only briefly (<see cref="FaultHostAsync" />): it cannot
    ///     acknowledge its message any more, and the broker has already put that back into the queue.
    /// </summary>
    private async Task ReplaceHostWithDeadConnectionAsync(bool connectionLost, CancellationToken cancellationToken)
    {
        if (!_lostConnection.Observe(connectionLost, TimeSpan.FromMilliseconds(Environment.TickCount64)))
        {
            return;
        }

        _logger.LogWarning(
            "Replacing the event host, because its listening connection has been dead for at least {Limit} although the " +
            "broker can be reached", LostConnectionWatch.Limit);
        Interlocked.Increment(ref _connectionReplacements);
        await FaultHostAsync(HostEnd.ConnectionDead, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Ends the Wolverine host when the listener of a failed start could not be found and disposed
    ///     (<see cref="_lostListeners" />): only the end of its connection removes it for certain. The same round starts the
    ///     next host with all endpoints. This interrupts every queue of the process, and a run of another queue that takes
    ///     longer than the drain timeout is delivered again, so the pause between two replacements doubles.
    /// </summary>
    private async Task ReplaceHostWithLostListenersAsync(CancellationToken cancellationToken)
    {
        string[] queues;
        lock (_lock)
        {
            queues = _lostListeners.Order(StringComparer.Ordinal).ToArray();
        }

        if (queues.Length == 0 || Environment.TickCount64 < _nextHostReplacement)
        {
            return;
        }

        _logger.LogWarning(
            "Replacing the event host, because the listener of a failed start was not found: {Queues}. The next replacement " +
            "is at least {Pause} away", string.Join(", ", queues), _hostReplacementPause);
        _nextHostReplacement = Environment.TickCount64 + (long)_hostReplacementPause.TotalMilliseconds;
        _hostReplacementPause = TimeSpan.FromTicks(Math.Min(_hostReplacementPause.Ticks * 2, MaximumHostReplacementPause.Ticks));
        Interlocked.Increment(ref _hostReplacements);
        await FaultHostAsync(HostEnd.Replaced, cancellationToken).ConfigureAwait(false);
    }

    private void ReportBrokerFailure(Exception exception)
    {
        if (_brokerProblem == null)
        {
            _logger.LogError(exception, "Broker login or connection failed; events do not flow until it is back");
        }

        _brokerProblem = (IsLoginRefused(exception) ? "Broker login refused: " : "Broker not reachable: ") +
                         exception.GetType().Name;
    }

    private static bool IsBrokerFailure(Exception exception)
    {
        for (var current = exception; current != null; current = current.InnerException)
        {
            if (current is Wolverine.Transports.BrokerInitializationException
                or RabbitMQ.Client.Exceptions.BrokerUnreachableException
                or RabbitMQ.Client.Exceptions.AuthenticationFailureException
                or RabbitMQ.Client.Exceptions.PossibleAuthenticationFailureException
                or System.Net.Sockets.SocketException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>A broker that answers but refuses the login ends the receive loops for good; an unreachable one does not.</summary>
    private static bool IsLoginRefused(Exception exception)
    {
        for (var current = exception; current != null; current = current.InnerException)
        {
            if (current is RabbitMQ.Client.Exceptions.AuthenticationFailureException
                or RabbitMQ.Client.Exceptions.PossibleAuthenticationFailureException)
            {
                return true;
            }
        }

        return false;
    }

    private enum HostEnd
    {
        LoginRefused,
        BrokerNotReachable,
        ConnectionDead,
        Replaced
    }

    /// <summary>
    ///     The endpoints that received until the login was refused are faulted (one Error each, as the bus endpoints
    ///     do), those of an unreachable broker or a replaced host are stopped (one Warning each) and the
    ///     Wolverine host is stopped; the supervisor starts it again when the broker accepts the login.
    /// </summary>
    private async Task FaultHostAsync(HostEnd reason, CancellationToken cancellationToken)
    {
        IHost? host;
        List<ListeningAgent> agents;
        List<string> faulted = [];
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            host = _host;
            _host = null;
            _runtime = null;
            _transport = null;
            _exchangesSeen.Clear();
            _preparedSenders.Clear();
            lock (_lock)
            {
                agents = TakeAgents();
                _lostListeners.Clear();
                foreach (var registration in _registrations.Where(r => r.IsCurrent))
                {
                    if (registration.State == ListenerState.Running)
                    {
                        faulted.Add(registration.Spec.QueueName);
                    }

                    registration.State = ListenerState.Faulted;
                }
            }
        }
        finally
        {
            _gate.Release();
        }

        foreach (var queue in faulted)
        {
            switch (reason)
            {
                case HostEnd.LoginRefused:
                    _logger.LogError("Receive endpoint faulted: {Queue} (broker login refused)", queue);
                    break;
                case HostEnd.BrokerNotReachable:
                    _logger.LogWarning("Receive endpoint stopped: {Queue} (broker not reachable)", queue);
                    break;
                default:
                    _logger.LogWarning("Receive endpoint stopped: {Queue} (event host replaced)", queue);
                    break;
            }
        }

        if (host == null)
        {
            return;
        }

        try
        {
            UseHostDrainTimeout(host);
            // The connection is gone, so a running handler cannot acknowledge any more: only a short wait for it. A host that
            // is replaced still has its connection.
            var drain = reason == HostEnd.Replaced ? HostDrainTimeout : TimeSpan.FromSeconds(5);
            await Task.WhenAny(DrainAgentsAsync(agents), Task.Delay(drain, cancellationToken)).ConfigureAwait(false);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeout.CancelAfter(TimeSpan.FromSeconds(10));
            await EndHostAsync(host, timeout.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Stopping the event host after the refused login failed");
        }
    }

    /// <summary>
    ///     A queue that goes away with its connection (auto-delete, exclusive, non-durable) is gone while the broker keeps
    ///     running: when the listening connection is lost and recovered, Wolverine's consumer does not declare it again
    ///     (an exclusive auto-delete queue it does, but without the exchange of the queue, so that fails as well).
    ///     The supervisor restarts the endpoint of such a queue, which declares queue and bindings again.
    ///     A non-exclusive queue is looked for every round with a passive declare from the probe connection (a missing
    ///     queue answers 404). An exclusive queue is never looked for that way: it belongs to Wolverine's listening
    ///     connection, and a passive declare from any other connection is a RESOURCE_LOCKED channel exception the broker
    ///     logs as an error while the queue is there (AB#11783, AB#11853). Its loss is read from its own listener instead:
    ///     a listener whose queue is gone cannot consume again and reports its channel as not connected (it keeps
    ///     rebuilding it); after <see cref="LostListenerRounds" /> such rounds the endpoint is restarted.
    ///     When the endpoint health cannot be read in a round, that round falls back to the passive declare for the
    ///     exclusive queues too (AB#11853): a RESOURCE_LOCKED answer means the queue is there, a missing queue is declared
    ///     again. The broker logs the locked answers as errors, but a lost listener is never left unnoticed.
    /// </summary>
    /// <param name="connectionLost">
    ///     The listening connection is down in this round. An exclusive queue can be declared only on it, so its restart waits
    ///     for the first round in which the connection is back; the rounds count all the same.
    /// </param>
    /// <param name="cancellationToken">Ends with the supervisor.</param>
    private async Task RestartLostQueuesAsync(bool connectionLost, CancellationToken cancellationToken)
    {
        ListenerRegistration[] volatileQueues;
        lock (_lock)
        {
            volatileQueues = _registrations
                .Where(r => r.State == ListenerState.Running && r.Agent != null && r.IsCurrent &&
                            (r.Spec.Exclusive || r.Spec.AutoDelete || !r.Spec.Durable))
                .ToArray();
        }

        var notConsuming = ListenersNotConsuming(volatileQueues.Where(r => r.Spec.Exclusive).ToArray());
        foreach (var registration in volatileQueues)
        {
            if (registration.Spec.Exclusive && notConsuming == null)
            {
                // The endpoint health could not be read this round: look for the queue with the probe instead.
                // The counter is left as it is, so a streak seen before resumes once the health is readable again.
                if (await QueueExistsAsync(registration.Spec.QueueName, cancellationToken).ConfigureAwait(false) != false)
                {
                    continue;
                }

                _logger.LogWarning(
                    "The exclusive queue {Queue} is gone while the broker runs (found by the fallback probe); declaring it again",
                    registration.Spec.QueueName);
                Interlocked.Increment(ref _lostListenerRestarts);
            }
            else if (registration.Spec.Exclusive)
            {
                if (!notConsuming!.Contains(registration))
                {
                    registration.NotConsumingRounds = 0;
                    continue;
                }

                if (++registration.NotConsumingRounds < LostListenerRounds || connectionLost)
                {
                    continue;
                }

                _logger.LogWarning(
                    "The receive endpoint {Queue} has not consumed for {Rounds} rounds while the broker runs (its exclusive queue is gone); declaring it again",
                    registration.Spec.QueueName, registration.NotConsumingRounds);
                Interlocked.Increment(ref _lostListenerRestarts);
            }
            else if (await QueueExistsAsync(registration.Spec.QueueName, cancellationToken).ConfigureAwait(false) != false)
            {
                continue;
            }
            else
            {
                _logger.LogWarning(
                    "The queue {Queue} is gone while the broker runs (its connection was lost); declaring it again",
                    registration.Spec.QueueName);
            }

            try
            {
                await StopListenerAsync(registration).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                _logger.LogDebug(e, "Stopping the receive endpoint {Queue} before its restart failed",
                    registration.Spec.QueueName);
            }

            registration.State = ListenerState.Faulted;
            await TryStartAsync(registration, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    ///     The registrations whose transport channel does not consume right now (Disconnected or Reconnecting), as their
    ///     listener reports it. A listener that reports no connection state (Unknown) is left alone.
    ///     Null when the health cannot be read: the caller then probes the exclusive queues for that round.
    /// </summary>
    private HashSet<ListenerRegistration>? ListenersNotConsuming(IReadOnlyCollection<ListenerRegistration> registrations)
    {
        if (registrations.Count == 0)
        {
            return [];
        }

        try
        {
            BeforeEndpointHealthRead?.Invoke();
            var notConsuming = registrations
                .Where(r => r.Agent?.Listener is IReportConnectionState
                {
                    ConnectionState: TransportConnectionState.Disconnected or TransportConnectionState.Reconnecting
                })
                .ToHashSet();
            _endpointHealthFailing = false;
            return notConsuming;
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            if (!_endpointHealthFailing)
            {
                _endpointHealthFailing = true;
                _logger.LogWarning(e,
                    "Could not read the state of the receive endpoints; probing the exclusive queues instead until it can be read again");
            }
            else
            {
                _logger.LogDebug(e, "Could not read the state of the receive endpoints");
            }

            return null;
        }
    }

    /// <summary>True when the queue exists (also an exclusive one of another connection), false when it is gone, null when unknown.</summary>
    internal async Task<bool?> QueueExistsAsync(string queueName, CancellationToken cancellationToken)
    {
        await _probeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_probeConnection is not { IsOpen: true })
            {
                _probeConnection = await OpenProbeConnectionAsync(cancellationToken).ConfigureAwait(false);
            }

            await using var channel = await _probeConnection.CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            if (IsExclusiveQueue(queueName))
            {
                Interlocked.Increment(ref _exclusiveQueueProbes);
            }

            await channel.QueueDeclarePassiveAsync(queueName, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException e)
        {
            return e.ShutdownReason?.ReplyCode switch
            {
                404 => false,
                405 => true,
                _ => null
            };
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            _logger.LogDebug(e, "Could not look for the queue {Queue}", queueName);
            return null;
        }
        finally
        {
            _probeGate.Release();
        }
    }

    private bool IsExclusiveQueue(string queueName)
    {
        lock (_lock)
        {
            return _registrations.Any(r => r.Spec.Exclusive && r.Spec.QueueName == queueName);
        }
    }

    private static TimeSpan Next(TimeSpan pause) => TimeSpan.FromTicks(Math.Min(pause.Ticks * 2, MaximumPause.Ticks));

    /// <summary>
    ///     A service provider that is disposed synchronously (test hosts, <c>WebApplicationFactory</c>, legacy shutdown
    ///     code) throws for a singleton that only implements <see cref="IAsyncDisposable" />. This runs the
    ///     asynchronous disposal on the thread pool so that it cannot deadlock on a synchronization context.
    /// </summary>
    public void Dispose() => Task.Run(async () => await DisposeAsync().ConfigureAwait(false)).GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        _stopping = true;
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await StopAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogWarning(e, "Stopping the event host failed");
        }

        await _probeGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await DropProbeConnectionAsync().ConfigureAwait(false);
        }
        finally
        {
            _probeGate.Release();
        }
    }
}

internal enum ListenerState
{
    Pending,
    Running,
    Faulted
}

internal sealed class ListenerRegistration(ListenerSpec spec, SemaphoreSlim? gate = null)
{
    public ListenerSpec Spec { get; } = spec;

    public ListenerState State { get; set; } = ListenerState.Pending;

    public bool IsDynamic { get; init; }

    public bool Disposed { get; set; }

    /// <summary>A later registration took the queue over: this one neither starts again nor counts for the health.</summary>
    public bool Superseded { get; set; }

    public bool IsCurrent => !Disposed && !Superseded;

    /// <summary>The listener of this registration while it runs; belongs to the Wolverine host that runs now.</summary>
    public ListeningAgent? Agent { get; set; }

    /// <summary>Rounds in a row in which the listener of this (exclusive) queue did not consume (supervisor only).</summary>
    public int NotConsumingRounds { get; set; }

    /// <summary>One start or stop at a time; shared by the registrations of the same queue.</summary>
    public SemaphoreSlim Gate { get; } = gate ?? new SemaphoreSlim(1, 1);

    public TaskCompletionSource Ready { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>The receive endpoints registered at configuration time; the host starts them with the event hub.</summary>
internal sealed class WolverineListenerRegistry
{
    private readonly List<ListenerSpec> _specs = [];

    /// <summary>The service provider the consumers are resolved from; set when the container is built.</summary>
    public IServiceProvider Services { get; set; } = null!;

    public IReadOnlyList<ListenerSpec> Specs => _specs;

    public void Add(ListenerSpec spec)
    {
        // One queue, several consumers of different message types (e.g. announce and withdraw of the CK method
        // handlers): one receive endpoint with all of them, as MassTransit's endpoint of that name had.
        var index = _specs.FindIndex(s => s.QueueName == spec.QueueName);
        if (index < 0)
        {
            _specs.Add(spec);
        }
        else
        {
            _specs[index] = _specs[index].Merge(spec);
        }
    }
}
