using System.Collections.Concurrent;
using System.Reflection;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.RabbitMQ;
using Wolverine.RabbitMQ.Internal;
using Wolverine.Runtime;
using Wolverine.Runtime.Handlers;
using RabbitMqTransportOptions = MassTransit.RabbitMqTransportOptions;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Runs the broadcast and routed events on Wolverine. Wolverine lives in a host of its own, started and stopped
///     with the event hub, so the service host keeps its registrations and the bus can still be started on demand.
///     The topology is declared by this class with the RabbitMQ client (Wolverine auto-provisions nothing), the
///     receive endpoints are added and removed at runtime, and the messages keep the MassTransit envelope so that
///     instances of earlier versions on the same broker still understand them.
/// </summary>
internal sealed class WolverineMessagingHost : IEventMessaging, IAsyncDisposable
{
    internal static readonly TimeSpan InitialPause = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan MaximumPause = TimeSpan.FromSeconds(60);

    private readonly IOptions<RabbitMqTransportOptions> _transportOptions;
    private readonly ILoggerFactory _loggerFactory;
    private readonly ILogger _logger;
    private readonly WolverineListenerRegistry _registry;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private readonly Lock _lock = new();
    private readonly List<ListenerRegistration> _registrations = [];
    private readonly ConcurrentDictionary<string, byte> _exchangesSeen = new();

    private IHost? _host;
    private IWolverineRuntime? _runtime;
    private RabbitMqTransport? _transport;
    private CancellationTokenSource? _running;
    private Task _loop = Task.CompletedTask;
    private volatile string? _brokerProblem;

    public WolverineMessagingHost(IOptions<RabbitMqTransportOptions> transportOptions, ILoggerFactory loggerFactory,
        WolverineListenerRegistry registry, IServiceProvider services)
    {
        _transportOptions = transportOptions;
        _loggerFactory = loggerFactory;
        _registry = registry;
        _registry.Services = services;
        _logger = loggerFactory.CreateLogger<WolverineMessagingHost>();
    }

    public bool IsStarted => _running != null;

    /// <summary>Why the events do not flow right now, or null when the broker is reachable and every endpoint receives.</summary>
    public string? Problem
    {
        get
        {
            if (_brokerProblem is { } broker)
            {
                return broker;
            }

            lock (_lock)
            {
                var down = _registrations.Where(r => r.State != ListenerState.Running && !r.Disposed)
                    .Select(r => r.Spec.QueueName).Order(StringComparer.Ordinal).ToList();
                return down.Count == 0 || _running == null ? null : "Receive endpoints not running: " + string.Join(", ", down);
            }
        }
    }

    /// <summary>Starts Wolverine (to send) without starting the receive endpoints.</summary>
    private async Task EnsureHostAsync(CancellationToken cancellationToken)
    {
        if (_host != null)
        {
            return;
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host != null)
            {
                return;
            }

            var factory = BrokerConnectionFactory.Create(_transportOptions.Value, "octo-eventhub-events");
            var host = new HostBuilder()
                .ConfigureServices(services =>
                {
                    services.AddSingleton(_loggerFactory);
                    services.AddSingleton(typeof(ILogger<>), typeof(Logger<>));
                })
                .UseWolverine(opts =>
                {
                    opts.Discovery.DisableConventionalDiscovery();
                    opts.ServiceName = "octo-eventhub";
                    // Every handler is a pre-built MessageHandler: there is no code to generate, so Roslyn is not needed.
                    opts.CodeGeneration.TypeLoadMode = JasperFx.CodeGeneration.TypeLoadMode.Static;
                    opts.UseRabbitMq(f =>
                    {
                        f.HostName = factory.HostName;
                        f.Port = factory.Port;
                        f.VirtualHost = factory.VirtualHost;
                        f.UserName = factory.UserName;
                        f.Password = factory.Password;
                        f.Ssl = factory.Ssl;
                        f.ClientProvidedName = factory.ClientProvidedName;
                    }).DisableSystemRequestReplyQueueDeclaration().DisableDeadLetterQueueing();
                })
                .Build();

            await host.StartAsync(cancellationToken).ConfigureAwait(false);
            _runtime = host.Services.GetRequiredService<IWolverineRuntime>();
            _transport = _runtime.Options.Transports.GetOrCreate<RabbitMqTransport>();
            _host = host;
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>Starts Wolverine and every receive endpoint, and supervises them until <see cref="StopAsync" />.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await EnsureHostAsync(cancellationToken).ConfigureAwait(false);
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
                    _registrations.Add(new ListenerRegistration(spec));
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
                foreach (var registration in _registrations.Where(r => !r.Disposed))
                {
                    registration.State = ListenerState.Pending;
                }

                // Dynamic registrations are not restored by the next start; the callers register them again.
                _registrations.RemoveAll(r => r.IsDynamic);
            }

            _exchangesSeen.Clear();
        }
        finally
        {
            _gate.Release();
        }

        try
        {
            await host.StopAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            host.Dispose();
        }
    }

    /// <summary>Adds a receive endpoint at runtime. It starts at once when the host runs, else with the host.</summary>
    public ListenerRegistration Register(ListenerSpec spec)
    {
        var registration = new ListenerRegistration(spec) { IsDynamic = true };
        lock (_lock)
        {
            _registrations.Add(registration);
        }

        if (_running != null)
        {
            _ = Task.Run(() => TryStartAsync(registration, CancellationToken.None));
        }

        return registration;
    }

    public async Task RemoveAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        registration.Disposed = true;
        lock (_lock)
        {
            _registrations.Remove(registration);
        }

        await StopListenerAsync(registration, cancellationToken).ConfigureAwait(false);
    }

    public async Task WaitUntilReadyAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        await registration.Ready.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Sends a message to an exchange (for a topic exchange with a routing key). It returns when the broker took it.</summary>
    public async Task SendToExchangeAsync(string exchangeName, string exchangeType, string? routingKey,
        object message, CancellationToken cancellationToken)
    {
        await EnsureHostAsync(cancellationToken).ConfigureAwait(false);
        var (_, transport) = Running();
        await EnsureExchangeAsync(exchangeName, exchangeType, cancellationToken).ConfigureAwait(false);

        RabbitMqEndpoint endpoint = string.IsNullOrEmpty(routingKey)
            ? transport.Exchanges[exchangeName]
            : transport.Exchanges[exchangeName].Topics[routingKey];
        PrepareSender(endpoint, _runtime!);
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

    /// <summary>The number of ready messages in a queue, or null when it cannot be read (a passive declare).</summary>
    public async Task<uint?> GetPendingMessageCountAsync(string queueName, CancellationToken cancellationToken)
    {
        await _probeGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_probeConnection is not { IsOpen: true })
            {
                _probeConnection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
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

    private static void PrepareSender(RabbitMqEndpoint endpoint, IWolverineRuntime runtime)
    {
        if (endpoint.Role == EndpointRole.Application && endpoint.Mode == EndpointMode.Inline)
        {
            return;
        }

        endpoint.IsExternallyOwned = true;
        endpoint.Mode = EndpointMode.Inline;
        endpoint.UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization());
        endpoint.Compile(runtime);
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

    private Task<IConnection> CreateConnectionAsync(CancellationToken cancellationToken)
    {
        var factory = BrokerConnectionFactory.Create(_transportOptions.Value, "octo-eventhub-topology");
        return factory.CreateConnectionAsync(cancellationToken);
    }

    private async Task StartPendingAsync(CancellationToken cancellationToken)
    {
        ListenerRegistration[] pending;
        lock (_lock)
        {
            pending = _registrations.Where(r => r.State != ListenerState.Running && !r.Disposed).ToArray();
        }

        foreach (var registration in pending)
        {
            await TryStartAsync(registration, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task TryStartAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        await registration.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (registration.Disposed || registration.State == ListenerState.Running || _runtime == null)
            {
                return;
            }

            await DeclareTopologyAsync(registration.Spec, cancellationToken).ConfigureAwait(false);
            var endpoint = BuildEndpoint(registration);
            await _runtime.Endpoints.StartListenerAsync(endpoint, cancellationToken).ConfigureAwait(false);
            registration.Endpoint = endpoint;
            if (registration.State == ListenerState.Faulted)
            {
                _logger.LogInformation("Receive endpoint recovered: {Queue}", registration.Spec.QueueName);
            }

            registration.State = ListenerState.Running;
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
            registration.Gate.Release();
        }
    }

    private RabbitMqQueue BuildEndpoint(ListenerRegistration registration)
    {
        var (runtime, transport) = Running();
        var spec = registration.Spec;
        var queue = transport.Queues[spec.QueueName];
        queue.IsDurable = spec.Durable;
        queue.AutoDelete = spec.AutoDelete;
        queue.IsExclusive = spec.Exclusive;
        queue.IsExternallyOwned = true;
        queue.IsListener = true;
        queue.UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization());
        if (spec.PrefetchCount is { } prefetch)
        {
            queue.PreFetchCount = (ushort)prefetch;
        }

        if (spec.ConcurrentMessageLimit is { } limit)
        {
            queue.MaxDegreeOfParallelism = limit;
        }

        var handler = (IMessageHandler)Activator.CreateInstance(
            typeof(EventListenerHandler<>).MakeGenericType(spec.MessageType),
            spec.QueueName, spec.Handler, (Func<object, Exception, Task>)((message, _) => MoveToErrorQueueAsync(spec, message)),
            _loggerFactory.CreateLogger(typeof(EventListenerHandler<>).Name), null)!;
        queue.MessageType = spec.MessageType;
        queue.RegisterStickyMessageHandler(spec.MessageType, handler);
        _ = runtime;
        return queue;
    }

    private async Task MoveToErrorQueueAsync(ListenerSpec spec, object message)
    {
        await SendToExchangeAsync(MessageNaming.GetErrorQueueName(spec.QueueName), "fanout", null, message,
            CancellationToken.None).ConfigureAwait(false);
    }

    private async Task StopListenerAsync(ListenerRegistration registration, CancellationToken cancellationToken)
    {
        await registration.Gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var runtime = _runtime;
            if (runtime != null && registration.Endpoint is { } endpoint && registration.State == ListenerState.Running)
            {
                await runtime.Endpoints.StopListenerAsync(endpoint, cancellationToken).ConfigureAwait(false);
            }

            registration.State = ListenerState.Pending;
        }
        finally
        {
            registration.Gate.Release();
        }
    }

    /// <summary>Declares the queue, its exchanges and bindings (an exclusive queue on the connection Wolverine consumes on).</summary>
    private async Task DeclareTopologyAsync(ListenerSpec spec, CancellationToken cancellationToken)
    {
        await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        var errorQueue = MessageNaming.GetErrorQueueName(spec.QueueName);
        await channel.ExchangeDeclareAsync(errorQueue, "fanout", true, false,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        await channel.QueueDeclareAsync(errorQueue, true, false, false, cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        await channel.QueueBindAsync(errorQueue, errorQueue, string.Empty, cancellationToken: cancellationToken)
            .ConfigureAwait(false);

        if (spec.DeclareQueueExchange)
        {
            await channel.ExchangeDeclareAsync(spec.QueueName, "fanout", true, false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        foreach (var binding in spec.Bindings)
        {
            await channel.ExchangeDeclareAsync(binding.ExchangeName, binding.ExchangeType, true, false,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        if (spec.Exclusive)
        {
            // An exclusive queue belongs to one connection: declare and bind it on the connection Wolverine consumes on.
            await using var exclusiveChannel = await OpenListeningChannelAsync(cancellationToken).ConfigureAwait(false);
            await DeclareQueueAndBindingsAsync(exclusiveChannel, spec, cancellationToken).ConfigureAwait(false);
            return;
        }

        await DeclareQueueAndBindingsAsync(channel, spec, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    ///     Opens a channel on the connection Wolverine consumes on. Wolverine keeps that connection internal and
    ///     RabbitMQ binds an exclusive queue only on the connection that declared it, so it is read by reflection.
    ///     The package version is pinned and the integration tests cover this path.
    /// </summary>
    private async Task<IChannel> OpenListeningChannelAsync(CancellationToken cancellationToken)
    {
        var transport = _transport ?? throw new InvalidOperationException("The event hub is not started.");
        const BindingFlags flags = BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic;
        var monitor = transport.GetType().GetProperty("ListeningConnection", flags)?.GetValue(transport)
                      ?? throw new InvalidOperationException(
                          "Wolverine's RabbitMQ listening connection is not available (changed in this Wolverine version?).");
        var connection = monitor.GetType().GetProperty("Connection", flags)?.GetValue(monitor) as IConnection;
        if (connection is not { IsOpen: true })
        {
            throw new InvalidOperationException("Wolverine's RabbitMQ listening connection is not open.");
        }

        return await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    private static async Task DeclareQueueAndBindingsAsync(IChannel channel, ListenerSpec spec,
        CancellationToken cancellationToken)
    {
        await channel.QueueDeclareAsync(spec.QueueName, spec.Durable, spec.Exclusive, spec.AutoDelete,
            cancellationToken: cancellationToken).ConfigureAwait(false);
        if (spec.DeclareQueueExchange)
        {
            await channel.QueueBindAsync(spec.QueueName, spec.QueueName, string.Empty,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }

        foreach (var binding in spec.Bindings)
        {
            await channel.QueueBindAsync(spec.QueueName, binding.ExchangeName, binding.RoutingKey,
                cancellationToken: cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task SuperviseAsync(CancellationToken cancellationToken)
    {
        var pause = InitialPause;
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(pause, cancellationToken).ConfigureAwait(false);
                var wasDown = _brokerProblem != null;
                try
                {
                    await using var connection = await CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                    _brokerProblem = null;
                }
                catch (Exception e) when (e is not OperationCanceledException)
                {
                    if (_brokerProblem == null)
                    {
                        _logger.LogError(e, "Broker login or connection failed; events do not flow until it is back");
                    }

                    _brokerProblem = "Broker not reachable or login refused: " + e.GetType().Name;
                    pause = Next(pause);
                    continue;
                }

                if (wasDown)
                {
                    await RestartRunningAsync(cancellationToken).ConfigureAwait(false);
                }

                await StartPendingAsync(cancellationToken).ConfigureAwait(false);
                pause = Problem == null ? InitialPause : Next(pause);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception e)
            {
                _logger.LogError(e, "Supervising the event endpoints failed; trying again");
                pause = Next(pause);
            }
        }
    }

    private static TimeSpan Next(TimeSpan pause) => TimeSpan.FromTicks(Math.Min(pause.Ticks * 2, MaximumPause.Ticks));

    /// <summary>After an outage every endpoint is declared and started again: a restarted broker lost its non-durable queues.</summary>
    private async Task RestartRunningAsync(CancellationToken cancellationToken)
    {
        ListenerRegistration[] running;
        lock (_lock)
        {
            running = _registrations.Where(r => r.State == ListenerState.Running && !r.Disposed).ToArray();
        }

        foreach (var registration in running)
        {
            try
            {
                await StopListenerAsync(registration, cancellationToken).ConfigureAwait(false);
                registration.State = ListenerState.Faulted;
                await TryStartAsync(registration, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                registration.State = ListenerState.Faulted;
                _logger.LogError(e, "Restarting the receive endpoint {Queue} failed", registration.Spec.QueueName);
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
            await StopAsync(timeout.Token).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogWarning(e, "Stopping the event host failed");
        }
    }
}

internal enum ListenerState
{
    Pending,
    Running,
    Faulted
}

internal sealed class ListenerRegistration(ListenerSpec spec)
{
    public ListenerSpec Spec { get; } = spec;

    public ListenerState State { get; set; } = ListenerState.Pending;

    public bool IsDynamic { get; init; }

    public bool Disposed { get; set; }

    public RabbitMqQueue? Endpoint { get; set; }

    public SemaphoreSlim Gate { get; } = new(1, 1);

    public TaskCompletionSource Ready { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
}

/// <summary>The receive endpoints registered at configuration time; the host starts them with the event hub.</summary>
internal sealed class WolverineListenerRegistry
{
    private readonly List<ListenerSpec> _specs = [];

    /// <summary>The service provider the consumers are resolved from; set when the container is built.</summary>
    public IServiceProvider Services { get; set; } = null!;

    public IReadOnlyList<ListenerSpec> Specs => _specs;

    public void Add(ListenerSpec spec) => _specs.Add(spec);
}
