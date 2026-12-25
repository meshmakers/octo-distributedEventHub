using System.Collections.Concurrent;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>An exchange of the broker the command exchange of an endpoint is bound to (the message-type exchange or the send exchange).</summary>
/// <param name="ExchangeName">Name of the fanout exchange.</param>
/// <param name="Durable">Durable exchange (the stable send exchange) or not.</param>
/// <param name="AutoDelete">Deleted by the broker when its last binding is gone.</param>
internal sealed record CommandBinding(string ExchangeName, bool Durable = true, bool AutoDelete = false);

/// <summary>Handles one delivered command; the third argument answers the request of the command.</summary>
internal delegate Task CommandEndpointHandler(object message, CommandDeliveryInfo delivery,
    RespondToCommandHandler respond, CancellationToken cancellationToken);

/// <summary>What a command endpoint declares on the broker and how its messages are handled (the topology MassTransit declared for it).</summary>
internal sealed class CommandEndpointSpec
{
    public required string QueueName { get; init; }

    public required Type MessageType { get; init; }

    /// <summary>Further message types the endpoint handles (the scheduler queue takes two commands); the handler tells them apart.</summary>
    public IReadOnlyList<Type> AdditionalMessageTypes { get; init; } = [];

    public bool Durable { get; init; }

    public bool AutoDelete { get; init; } = true;

    public bool Exclusive { get; init; }

    public int? PrefetchCount { get; init; }

    public int? ConcurrentMessageLimit { get; init; }

    /// <summary>Faults are logged and swallowed: no retry, no fault answer, no error queue copy (sensitive payloads).</summary>
    public bool SuppressFaults { get; init; }

    /// <summary>Exchanges bound to the exchange of the queue (the send exchange of a shared endpoint, the message-type exchange).</summary>
    public IReadOnlyList<CommandBinding> Bindings { get; init; } = [];

    public required CommandEndpointHandler Handler { get; init; }
}

/// <summary>Command endpoints of DI-registered consumers, read by the <see cref="CommandConsumerHost" /> when it starts.</summary>
internal sealed class CommandEndpointRegistry
{
    private readonly List<CommandEndpointSpec> _specs = [];

    /// <summary>The service provider the consumers are resolved from; set when the container is built.</summary>
    public IServiceProvider Services { get; set; } = null!;

    public IReadOnlyList<CommandEndpointSpec> Specs => _specs;

    public void Add(CommandEndpointSpec spec) => _specs.Add(spec);
}

/// <summary>One command endpoint of the host: its supervision loop and its state.</summary>
internal sealed class CommandEndpoint
{
    private readonly TaskCompletionSource _ready = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private TaskCompletionSource _firstRound = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile bool _consuming;
    private volatile bool _faulted;

    internal CommandEndpoint(CommandEndpointSpec spec)
    {
        Spec = spec;
    }

    public CommandEndpointSpec Spec { get; }

    public string Name => Spec.QueueName;

    /// <summary>Consuming now: the consumer is registered on a channel of an open connection.</summary>
    public bool IsConsuming => _consuming;

    /// <summary>The endpoint was consuming or tried to and does not now (a lost channel, a refused login).</summary>
    public bool IsFaulted => _faulted;

    /// <summary>Completes with the first consumer that was registered on the broker.</summary>
    public Task Ready => _ready.Task;

    /// <summary>Ends the supervision of the current run; every run has its own.</summary>
    internal CancellationTokenSource Stop { get; private set; } = new();

    internal bool Running { get; set; }

    internal void Begin()
    {
        Stop = new CancellationTokenSource();
        _firstRound = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Running = true;
    }

    /// <summary>Completes when the first attempt of this run to consume has ended, whatever its outcome.</summary>
    internal Task FirstRound => _firstRound.Task;

    internal void FirstRoundDone() => _firstRound.TrySetResult();

    internal Task Loop { get; set; } = Task.CompletedTask;

    internal void MarkConsuming()
    {
        _consuming = true;
        _faulted = false;
        _ready.TrySetResult();
    }

    internal void MarkDown() => _consuming = false;

    internal void MarkFaulted()
    {
        _consuming = false;
        _faulted = true;
    }
}

/// <summary>
///     Runs the command endpoints on RabbitMQ.Client: one connection of the process for all of them (one login per
///     round, whatever the number of endpoints), one channel per endpoint for the consumer and one for the answers.
///     A lost connection, a refused login or a closed channel is retried for ever with growing pauses, the endpoint
///     keeps its handler. Delivered commands are read from and answered in the MassTransit envelope, so requesters and
///     responders of this library and of MassTransit 8.5.12 understand each other (<see cref="MassTransitEnvelopeCodec" />).
/// </summary>
internal sealed class CommandConsumerHost : IDisposable, IAsyncDisposable
{
    internal static readonly TimeSpan InitialPause = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan MaximumPause = TimeSpan.FromSeconds(60);

    /// <summary>MassTransit's retry of every consumer of the hub (AB#4348): the attempts wait 1 s, 5 s and 15 s.</summary>
    internal static readonly TimeSpan[] RetryIntervals =
        [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)];

    private const int DefaultPrefetch = 16;

    /// <summary>How long a stop waits for the commands that are being handled.</summary>
    internal static readonly TimeSpan DrainTimeout = TimeSpan.FromSeconds(30);

    private readonly IOptions<BrokerTransportOptions> _options;
    private readonly CommandEndpointRegistry _registry;
    private readonly ILogger<CommandConsumerHost> _logger;
    private readonly List<CommandEndpoint> _endpoints = [];
    private readonly SemaphoreSlim _connectGate = new(1, 1);
    private readonly CancellationTokenSource _stopping = new();
    private readonly object _lock = new();
    private readonly EndpointRecoveryMetrics _metrics = new();

    private IConnection? _connection;
    private int _failedConnects;
    private long _nextConnectAt;
    private Exception? _lastConnectFailure;
    private bool _started;
    private bool _registryRead;
    private volatile bool _disposed;

    public CommandConsumerHost(IOptions<BrokerTransportOptions> options, CommandEndpointRegistry registry,
        IServiceProvider services, ILogger<CommandConsumerHost> logger)
    {
        registry.Services = services;
        _options = options;
        _registry = registry;
        _logger = logger;
    }

    /// <summary>Logins this host was refused or failed (for tests and metrics).</summary>
    public int FailedConnects => _failedConnects;

    /// <summary>Names of the endpoints that were consuming or tried to, and do not consume now.</summary>
    public IReadOnlyList<string> FaultedEndpoints
    {
        get
        {
            lock (_lock)
            {
                return _endpoints.Where(e => e.IsFaulted).Select(e => e.Name).Order(StringComparer.Ordinal).ToList();
            }
        }
    }

    /// <summary>True between <see cref="StartAsync" /> and the next <see cref="StopAsync" />.</summary>
    internal bool IsStarted
    {
        get
        {
            lock (_lock)
            {
                return _started;
            }
        }
    }

    /// <summary>The endpoints registered now (the specs a test or a diagnosis reads).</summary>
    internal IReadOnlyList<CommandEndpoint> Endpoints
    {
        get
        {
            lock (_lock)
            {
                return _endpoints.ToList();
            }
        }
    }

    /// <summary>
    ///     Starts the DI-registered endpoints and every endpoint registered later, and returns when each of them has made
    ///     its first attempt to consume (as the bus did): a broker that cannot be reached or refuses the login does not
    ///     fail the start, the supervision goes on.
    /// </summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        List<CommandEndpoint> toStart;
        lock (_lock)
        {
            if (_started)
            {
                return;
            }

            _started = true;
            if (!_registryRead)
            {
                _registryRead = true;
                foreach (var spec in _registry.Specs)
                {
                    _endpoints.Add(new CommandEndpoint(spec));
                }
            }

            toStart = _endpoints.Where(e => !e.Running).ToList();
        }

        foreach (var endpoint in toStart)
        {
            Run(endpoint);
        }

        await Task.WhenAll(toStart.Select(e => e.FirstRound)).WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Stops every endpoint; a later <see cref="StartAsync" /> starts them again, with the same handlers.</summary>
    public async Task StopAsync(CancellationToken cancellationToken)
    {
        List<CommandEndpoint> endpoints;
        lock (_lock)
        {
            _started = false;
            endpoints = _endpoints.ToList();
        }

        foreach (var endpoint in endpoints)
        {
            await StopEndpointAsync(endpoint, cancellationToken).ConfigureAwait(false);
        }

        await CloseConnectionAsync().ConfigureAwait(false);
    }

    /// <summary>Registers an endpoint at run time; it starts at once when the host runs, else with <see cref="StartAsync" />.</summary>
    public CommandEndpoint Register(CommandEndpointSpec spec)
    {
        var endpoint = new CommandEndpoint(spec);
        bool run;
        lock (_lock)
        {
            _endpoints.Add(endpoint);
            run = _started;
        }

        if (run)
        {
            Run(endpoint);
        }

        return endpoint;
    }

    /// <summary>Removes an endpoint on purpose: its consumer stops and nothing starts it again.</summary>
    public async Task RemoveAsync(CommandEndpoint endpoint, CancellationToken cancellationToken)
    {
        lock (_lock)
        {
            _endpoints.Remove(endpoint);
        }

        await StopEndpointAsync(endpoint, cancellationToken).ConfigureAwait(false);
        if (endpoint.IsFaulted)
        {
            // Removed on purpose: not faulted any more, but not recovered either.
            _metrics.Removed(endpoint.Name);
        }
    }

    private void Run(CommandEndpoint endpoint)
    {
        endpoint.Begin();
        endpoint.Loop = Task.Run(() => SuperviseAsync(endpoint), CancellationToken.None);
    }

    private static async Task StopEndpointAsync(CommandEndpoint endpoint, CancellationToken cancellationToken)
    {
        await endpoint.Stop.CancelAsync().ConfigureAwait(false);
        try
        {
            await endpoint.Loop.WaitAsync(cancellationToken).ConfigureAwait(false);
            endpoint.Running = false;
        }
        catch (OperationCanceledException)
        {
            // A stop that waits for a long-running consumer ends with the caller's timeout.
        }
    }

    private async Task SuperviseAsync(CommandEndpoint endpoint)
    {
        var token = CancellationTokenSource.CreateLinkedTokenSource(endpoint.Stop.Token, _stopping.Token).Token;
        var wasDown = false;
        var reported = false;
        var round = 0;
        while (!token.IsCancellationRequested)
        {
            try
            {
                var connection = await GetConnectionAsync(token).ConfigureAwait(false);
                await using var run = new EndpointRun(this, endpoint, connection);
                await run.StartAsync(token).ConfigureAwait(false);
                if (wasDown)
                {
                    _logger.LogInformation("Receive endpoint recovered: {EndpointName}", endpoint.Name);
                }

                wasDown = false;
                reported = false;
                round = 0;
                if (endpoint.IsFaulted)
                {
                    _metrics.Recovered(endpoint.Name);
                }

                endpoint.MarkConsuming();
                endpoint.FirstRoundDone();
                await run.Closed.WaitAsync(token).ConfigureAwait(false);
                endpoint.MarkDown();
                _logger.LogWarning("Receive endpoint lost its channel: {EndpointName} ({Reason})", endpoint.Name,
                    run.CloseReason);
                wasDown = true;
                await InvalidateConnectionAsync(connection).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (token.IsCancellationRequested)
            {
                break;
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                // As the event host reports them: a refused login (or any other failure of the endpoint) is a fault with
                // one Error per endpoint and outage, an unreachable broker is only retried (one Warning). Alerts match
                // the text in front of the name: keep it.
                var unreachable = IsBrokerUnreachable(e);
                if (!unreachable)
                {
                    if (!endpoint.IsFaulted)
                    {
                        _metrics.Faulted(endpoint.Name);
                    }

                    endpoint.MarkFaulted();
                }
                else
                {
                    endpoint.MarkDown();
                }

                if (!reported && (!unreachable || !wasDown))
                {
                    reported = true;
                    if (unreachable)
                    {
                        _logger.LogWarning("Receive endpoint stopped: {EndpointName} (broker not reachable)",
                            endpoint.Name);
                    }
                    else
                    {
                        _logger.LogError("Receive endpoint faulted: {EndpointName} ({Reason})", endpoint.Name,
                            IsLoginRefused(e) ? "broker login refused" : e.GetBaseException().Message);
                    }
                }

                wasDown = true;
                endpoint.FirstRoundDone();
            }

            try
            {
                await Task.Delay(GetPause(round++, Random.Shared.NextDouble()), token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        endpoint.MarkDown();
        endpoint.FirstRoundDone();
    }

    /// <summary>A broker that answers but refuses the login is a fault of the endpoint; an unreachable one is not.</summary>
    internal static bool IsLoginRefused(Exception exception)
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

    internal static bool IsBrokerUnreachable(Exception exception)
    {
        if (IsLoginRefused(exception))
        {
            return false;
        }

        for (var current = exception; current != null; current = current.InnerException)
        {
            if (current is RabbitMQ.Client.Exceptions.BrokerUnreachableException
                or RabbitMQ.Client.Exceptions.AlreadyClosedException
                or RabbitMQ.Client.Exceptions.ConnectFailureException
                or RabbitMQ.Client.Exceptions.OperationInterruptedException
                    { ShutdownReason.ReplyCode: 320 or 541 }
                or System.Net.Sockets.SocketException
                or System.IO.IOException
                or TimeoutException)
            {
                return true;
            }
        }

        return false;
    }

    /// <summary>Pause before a round: 5 s, doubled per round up to 60 s, shortened by up to a quarter at random.</summary>
    internal static TimeSpan GetPause(int round, double random)
    {
        var pause = round >= 4 ? MaximumPause : InitialPause * (1 << round);
        return pause * (1 - random / 4);
    }

    /// <summary>
    ///     The connection of the process. After a failed login the next login is not made before the pause of the failure
    ///     has passed, so the number of endpoints does not multiply the logins of a round.
    /// </summary>
    private async Task<IConnection> GetConnectionAsync(CancellationToken cancellationToken)
    {
        await _connectGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_connection is { IsOpen: true })
            {
                return _connection;
            }

            if (Environment.TickCount64 < Interlocked.Read(ref _nextConnectAt) && _lastConnectFailure != null)
            {
                throw new InvalidOperationException("The broker login failed shortly before", _lastConnectFailure);
            }

            await CloseConnectionCoreAsync().ConfigureAwait(false);
            var factory = BrokerConnectionFactory.Create(_options.Value, "octo-eventhub-command-consumers");
            // Recovery is ours: one login per round for all endpoints, started from the supervision loops.
            factory.AutomaticRecoveryEnabled = false;
            factory.TopologyRecoveryEnabled = false;
            try
            {
                _connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                _failedConnects = 0;
                _lastConnectFailure = null;
                return _connection;
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                _lastConnectFailure = e;
                var failed = Interlocked.Increment(ref _failedConnects);
                Interlocked.Exchange(ref _nextConnectAt,
                    Environment.TickCount64 + (long)GetPause(failed - 1, 0).TotalMilliseconds / 2);
                if (failed > 1 && IsLoginRefused(e))
                {
                    // Once per round of logins, as the supervisor of the former bus said it. Alerts match the text in
                    // front of the reason: keep it.
                    int waiting;
                    lock (_lock)
                    {
                        waiting = _endpoints.Count(endpoint => !endpoint.IsConsuming);
                    }

                    _logger.LogWarning("Broker login still fails, {EndpointCount} receive endpoints wait for it: {Reason}",
                        waiting, e.GetBaseException().Message);
                }

                throw;
            }
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private async Task InvalidateConnectionAsync(IConnection connection)
    {
        await _connectGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (ReferenceEquals(_connection, connection) && !connection.IsOpen)
            {
                await CloseConnectionCoreAsync().ConfigureAwait(false);
            }
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private async Task CloseConnectionAsync()
    {
        await _connectGate.WaitAsync().ConfigureAwait(false);
        try
        {
            await CloseConnectionCoreAsync().ConfigureAwait(false);
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private async Task CloseConnectionCoreAsync()
    {
        var connection = _connection;
        _connection = null;
        if (connection == null)
        {
            return;
        }

        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            _logger.LogDebug(e, "Closing the command consumer connection failed");
        }
    }

    /// <summary>
    ///     A service provider that is disposed synchronously (test hosts, <c>WebApplicationFactory</c>, legacy shutdown
    ///     code) throws for a singleton that only implements <see cref="IAsyncDisposable" />. This runs the
    ///     asynchronous disposal on the thread pool so that it cannot deadlock on a synchronization context.
    /// </summary>
    public void Dispose() => Task.Run(async () => await DisposeAsync().ConfigureAwait(false)).GetAwaiter().GetResult();

    public async ValueTask DisposeAsync()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        await _stopping.CancelAsync().ConfigureAwait(false);
        List<CommandEndpoint> endpoints;
        lock (_lock)
        {
            endpoints = _endpoints.ToList();
        }

        foreach (var endpoint in endpoints)
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(10));
            await StopEndpointAsync(endpoint, timeout.Token).ConfigureAwait(false);
        }

        await CloseConnectionAsync().ConfigureAwait(false);
        _connectGate.Dispose();
        _metrics.Dispose();
    }

    /// <summary>The consumer of one endpoint on one connection: its channels, its declarations and its deliveries.</summary>
    private sealed class EndpointRun : IAsyncDisposable
    {
        private readonly CommandConsumerHost _host;
        private readonly CommandEndpoint _endpoint;
        private readonly IConnection _connection;
        private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly SemaphoreSlim _publishGate = new(1, 1);
        private readonly SemaphoreSlim? _concurrency;
        private readonly ConcurrentDictionary<string, byte> _declared = new();
        private IChannel? _consumeChannel;
        private IChannel? _publishChannel;
        private string? _consumerTag;
        private int _active;
        private volatile bool _stopping;

        public EndpointRun(CommandConsumerHost host, CommandEndpoint endpoint, IConnection connection)
        {
            _host = host;
            _endpoint = endpoint;
            _connection = connection;
            if (endpoint.Spec.ConcurrentMessageLimit is { } limit)
            {
                _concurrency = new SemaphoreSlim(limit, limit);
            }
        }

        public Task Closed => _closed.Task;

        public string? CloseReason { get; private set; }

        public async Task StartAsync(CancellationToken cancellationToken)
        {
            var spec = _endpoint.Spec;
            var prefetch = (ushort)Math.Clamp(spec.PrefetchCount ?? DefaultPrefetch, 1, ushort.MaxValue);
            _publishChannel = await _connection.CreateChannelAsync(cancellationToken: cancellationToken)
                .ConfigureAwait(false);
            _consumeChannel = await _connection.CreateChannelAsync(
                new CreateChannelOptions(false, false, consumerDispatchConcurrency: prefetch),
                cancellationToken).ConfigureAwait(false);
            _consumeChannel.ChannelShutdownAsync += (_, args) =>
            {
                CloseReason = args.ReplyText;
                _closed.TrySetResult();
                return Task.CompletedTask;
            };
            _publishChannel.ChannelShutdownAsync += (_, args) =>
            {
                CloseReason ??= args.ReplyText;
                _closed.TrySetResult();
                return Task.CompletedTask;
            };

            await DeclareAsync(_consumeChannel, spec, cancellationToken).ConfigureAwait(false);
            await _consumeChannel.BasicQosAsync(0, prefetch, false, cancellationToken).ConfigureAwait(false);
            var consumer = new AsyncEventingBasicConsumer(_consumeChannel);
            consumer.ReceivedAsync += OnDeliveredAsync;
            consumer.ShutdownAsync += (_, args) =>
            {
                CloseReason ??= args.ReplyText;
                _closed.TrySetResult();
                return Task.CompletedTask;
            };
            _consumerTag = await _consumeChannel.BasicConsumeAsync(spec.QueueName, false, consumer, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>
        ///     The topology of a MassTransit receive endpoint: the exchange of the queue (durability of the queue, deleted
        ///     with a temporary one), the queue bound to it, and the exchanges bound to the exchange of the queue.
        /// </summary>
        private static async Task DeclareAsync(IChannel channel, CommandEndpointSpec spec,
            CancellationToken cancellationToken)
        {
            await channel.ExchangeDeclareAsync(spec.QueueName, ExchangeType.Fanout, spec.Durable,
                spec.AutoDelete || spec.Exclusive, cancellationToken: cancellationToken).ConfigureAwait(false);
            await channel.QueueDeclareAsync(spec.QueueName, spec.Durable, spec.Exclusive, spec.AutoDelete,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            await channel.QueueBindAsync(spec.QueueName, spec.QueueName, string.Empty,
                cancellationToken: cancellationToken).ConfigureAwait(false);
            foreach (var binding in spec.Bindings)
            {
                await channel.ExchangeDeclareAsync(binding.ExchangeName, ExchangeType.Fanout, binding.Durable,
                    binding.AutoDelete, cancellationToken: cancellationToken).ConfigureAwait(false);
                await channel.ExchangeBindAsync(spec.QueueName, binding.ExchangeName, string.Empty,
                    cancellationToken: cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task OnDeliveredAsync(object sender, BasicDeliverEventArgs args)
        {
            var channel = _consumeChannel!;
            // Counted before the stop flag is read: a stop waits for what is counted, and what starts after the flag is
            // set is left unacknowledged for the broker to deliver to the next consumer, without having run.
            Interlocked.Increment(ref _active);
            try
            {
                if (_stopping)
                {
                    return;
                }

                if (_concurrency != null)
                {
                    await _concurrency.WaitAsync().ConfigureAwait(false);
                }

                try
                {
                    await HandleAsync(args).ConfigureAwait(false);
                    await channel.BasicAckAsync(args.DeliveryTag, false).ConfigureAwait(false);
                }
                finally
                {
                    _concurrency?.Release();
                }
            }
            catch (Exception e) when (e is not OutOfMemoryException)
            {
                // The channel is gone (or the host stops): the broker redelivers the message to the next consumer.
                _host._logger.LogWarning(e, "Command on {QueueName} could not be settled; the broker redelivers it",
                    _endpoint.Name);
            }
            finally
            {
                Interlocked.Decrement(ref _active);
            }
        }

        private async Task HandleAsync(BasicDeliverEventArgs args)
        {
            var spec = _endpoint.Spec;
            var body = args.Body.ToArray();
            var envelope = MassTransitEnvelopeCodec.TryRead(body);
            object? message = null;
            var handledType = envelope == null
                ? null
                : new[] { spec.MessageType }.Concat(spec.AdditionalMessageTypes)
                    .FirstOrDefault(t => envelope.MessageTypes.Contains(MassTransitEnvelopeCodec.Urn(t)));
            if (envelope is { Message: { } json } && handledType != null)
            {
                try
                {
                    message = MassTransitEnvelopeCodec.Deserialize(json, handledType);
                }
                catch (Exception e) when (e is System.Text.Json.JsonException or NotSupportedException)
                {
                    await FaultAsync(args, body, envelope, null, e).ConfigureAwait(false);
                    return;
                }
            }

            if (envelope == null || message == null)
            {
                if (!spec.SuppressFaults)
                {
                    await MoveAsync(spec.QueueName + "_skipped", body, args.BasicProperties).ConfigureAwait(false);
                }

                return;
            }

            var delivery = new CommandDeliveryInfo(args.Redelivered, 0, 0,
                Guid.TryParse(envelope.MessageId, out var messageId) ? messageId : null);
            // The process span joins the trace of the sender (also a MassTransit 8.5.12 sender) and is the current
            // activity of the handler, so the spans the handler starts are in the same trace.
            using var process = CommandDiagnostics.StartProcess(spec.QueueName, envelope, args.BasicProperties);
            for (var attempt = 0;; attempt++)
            {
                try
                {
                    await spec.Handler(message, delivery with { RetryAttempt = attempt },
                        response => RespondAsync(envelope, response), _host._stopping.Token).ConfigureAwait(false);
                    return;
                }
                catch (Exception e) when (e is not OutOfMemoryException &&
                                          !(e is OperationCanceledException && _host._stopping.IsCancellationRequested))
                {
                    process?.SetStatus(System.Diagnostics.ActivityStatusCode.Error, e.Message);
                    if (spec.SuppressFaults)
                    {
                        // Swallowed on purpose: a rethrow would retry the handler and send a fault carrying the full
                        // (sensitive) message body. The message itself is never logged.
                        _host._logger.LogError(e,
                            "Command handler on {QueueName} failed for message {MessageId}; fault suppressed",
                            spec.QueueName, envelope.MessageId);
                        return;
                    }

                    if (attempt >= RetryIntervals.Length)
                    {
                        await FaultAsync(args, body, envelope, message, e).ConfigureAwait(false);
                        return;
                    }

                    _host._logger.LogWarning(e, "Command handler on {QueueName} failed (attempt {Attempt}); retrying",
                        spec.QueueName, attempt + 1);
                    await Task.Delay(RetryIntervals[attempt], _host._stopping.Token).ConfigureAwait(false);
                }
            }
        }

        /// <summary>Answers the request of the command: to the response address of its envelope, none for a send without reply.</summary>
        private async Task RespondAsync(IncomingEnvelope request, object response)
        {
            if (request.ResponseAddress is not { } address || request.RequestId is not { } requestId)
            {
                _host._logger.LogDebug("Command on {QueueName} carries no reply address; the response is dropped",
                    _endpoint.Name);
                return;
            }

            var body = MassTransitEnvelopeCodec.WriteResponse(response, requestId, address, request.ConversationId);
            await PublishAsync(address, body, MassTransitEnvelopeCodec.Properties(false, null)).ConfigureAwait(false);
        }

        /// <summary>Retries are used up: the requester gets the fault, the message goes to the error queue.</summary>
        private async Task FaultAsync(BasicDeliverEventArgs args, byte[] body, IncomingEnvelope envelope,
            object? message, Exception exception)
        {
            var spec = _endpoint.Spec;
            if (spec.SuppressFaults)
            {
                _host._logger.LogError(exception,
                    "Command handler on {QueueName} failed for message {MessageId}; fault suppressed", spec.QueueName,
                    envelope.MessageId);
                return;
            }

            _host._logger.LogError(exception, "Command on {QueueName} faulted for message {MessageId}", spec.QueueName,
                envelope.MessageId);
            var address = envelope.FaultAddress ?? envelope.ResponseAddress;
            if (address != null && envelope.RequestId != null && message != null)
            {
                try
                {
                    var fault = MassTransitEnvelopeCodec.WriteFault(message, exception, envelope.RequestId, address,
                        envelope.ConversationId, envelope.MessageId);
                    await PublishAsync(address, fault, MassTransitEnvelopeCodec.Properties(false, null))
                        .ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    _host._logger.LogWarning(e, "The fault of a command on {QueueName} could not be sent", spec.QueueName);
                }
            }

            await MoveAsync(spec.QueueName + "_error", body, args.BasicProperties).ConfigureAwait(false);
        }

        private async Task MoveAsync(string queueName, byte[] body, IReadOnlyBasicProperties properties)
        {
            await _publishGate.WaitAsync().ConfigureAwait(false);
            try
            {
                var channel = _publishChannel!;
                if (_declared.TryAdd("queue:" + queueName, 0))
                {
                    await channel.ExchangeDeclareAsync(queueName, ExchangeType.Fanout, true, false).ConfigureAwait(false);
                    await channel.QueueDeclareAsync(queueName, true, false, false).ConfigureAwait(false);
                    await channel.QueueBindAsync(queueName, queueName, string.Empty).ConfigureAwait(false);
                }

                var copy = new BasicProperties(properties);
                await channel.BasicPublishAsync(queueName, string.Empty, false, copy, body).ConfigureAwait(false);
            }
            finally
            {
                _publishGate.Release();
            }
        }

        private async Task PublishAsync(string address, byte[] body, BasicProperties properties)
        {
            var exchange = MassTransitEnvelopeCodec.ExchangeNameOf(address);
            var temporary = address.Contains("temporary=true", StringComparison.Ordinal);
            await _publishGate.WaitAsync().ConfigureAwait(false);
            try
            {
                var channel = _publishChannel!;
                // As MassTransit sends to an address: the exchange is declared with the flags of the address, so an
                // answer to a requester that is gone does not close the channel with a 404.
                await channel.ExchangeDeclareAsync(exchange, ExchangeType.Fanout, !temporary, temporary)
                    .ConfigureAwait(false);
                await channel.BasicPublishAsync(exchange, string.Empty, false, properties, body).ConfigureAwait(false);
            }
            finally
            {
                _publishGate.Release();
            }
        }

        public async ValueTask DisposeAsync()
        {
            _stopping = true;
            if (_consumeChannel is { IsOpen: true } consume && _consumerTag != null)
            {
                try
                {
                    await consume.BasicCancelAsync(_consumerTag).ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    // The channel is closed below.
                }
            }

            // Commands already delivered are completed and answered before the channels close, as MassTransit does on a
            // graceful stop; a rolling update must not lose them.
            var deadline = Environment.TickCount64 + (long)DrainTimeout.TotalMilliseconds;
            while (Volatile.Read(ref _active) > 0 && Environment.TickCount64 < deadline)
            {
                await Task.Delay(25).ConfigureAwait(false);
            }

            foreach (var channel in new[] { _consumeChannel, _publishChannel })
            {
                if (channel == null)
                {
                    continue;
                }

                try
                {
                    await channel.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception e) when (e is not OutOfMemoryException)
                {
                    // Closed with the connection.
                }
            }

            _concurrency?.Dispose();
            _publishGate.Dispose();
        }
    }
}
