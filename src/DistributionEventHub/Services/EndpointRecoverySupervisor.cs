using System.Runtime.CompilerServices;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using RabbitMQ.Client.Exceptions;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Restarts receive endpoints that MassTransit gave up, inside the running process.
/// </summary>
/// <remarks>
///     MassTransit retries an unreachable broker for ever, but ends the receive loop of an endpoint for good when the
///     broker refuses the login (<c>ReceiveTransport Cannot Retry</c>). A failing broker refuses valid logins too, so the
///     process would keep running and never receive a message again. The supervisor watches every endpoint of the bus
///     (configured at start, connected later, the reply endpoint of the bus). While endpoints are given up it checks the
///     login with one connection of its own per round, whatever the number of endpoints, with growing pauses and without
///     an end; only when the login works it stops and starts the endpoints, which keep their consumers.
///     A stopped bus starts nothing, but what was down is remembered: MassTransit skips a faulted endpoint when the bus is
///     started again, and the start succeeds without it.
/// </remarks>
internal sealed class EndpointRecoverySupervisor : IReceiveEndpointObserver, IBusObserver, IDisposable
{
    internal static readonly TimeSpan InitialPause = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan MaximumPause = TimeSpan.FromSeconds(60);

    /// <summary>How long a round waits for its endpoints before the next one may start for the others.</summary>
    private static readonly TimeSpan RoundTimeout = TimeSpan.FromSeconds(30);

    private readonly Lock _lock = new();

    /// <summary>Endpoints that reported a fault and were not ready since, given up or still retried by MassTransit.</summary>
    private readonly Dictionary<IReceiveEndpoint, DownEndpoint> _down = new(ReferenceEqualityComparer.Instance);

    /// <summary>Endpoints removed on purpose. Weak, so that it keeps none of them alive.</summary>
    private readonly ConditionalWeakTable<IReceiveEndpoint, object?> _removed = [];

    private readonly ILogger _logger;
    private readonly Func<CancellationToken, Task> _checkLogin;
    private readonly TimeProvider _time;
    private readonly EndpointRecoveryMetrics _metrics;

    private CancellationTokenSource? _running;
    private Task _loop = Task.CompletedTask;
    private bool _loopActive;
    private bool _stopping;

    public EndpointRecoverySupervisor(IOptions<RabbitMqTransportOptions> options,
        ILogger<EndpointRecoverySupervisor> logger)
        : this(logger, cancellationToken => CheckLoginAsync(options.Value, cancellationToken), TimeProvider.System)
    {
    }

    internal EndpointRecoverySupervisor(ILogger logger, Func<CancellationToken, Task> checkLogin, TimeProvider time)
    {
        _logger = logger;
        _checkLogin = checkLogin;
        _time = time;
        _metrics = new EndpointRecoveryMetrics();
    }

    /// <summary>Names of the endpoints that gave up and do not receive yet.</summary>
    public IReadOnlyList<string> FaultedEndpoints
    {
        get
        {
            lock (_lock)
            {
                return _down.Values.Where(e => e.GivenUp).Select(e => e.Name).Order(StringComparer.Ordinal).ToList();
            }
        }
    }

    public void PostCreate(IBus bus) => bus.ConnectReceiveEndpointObserver(this);

    public void CreateFaulted(Exception exception)
    {
    }

    public Task PreStart(IBus bus)
    {
        lock (_lock)
        {
            _stopping = false;
        }

        return Task.CompletedTask;
    }

    public Task PostStart(IBus bus, Task<BusReady> busReady)
    {
        lock (_lock)
        {
            // Only a started bus is supervised: a failed start is reported to the caller, who owns the next attempt.
            _running = new CancellationTokenSource();
            EnsureLoop();
        }

        return Task.CompletedTask;
    }

    public Task StartFaulted(IBus bus, Exception exception) => Task.CompletedTask;

    /// <summary>Ends every recovery before MassTransit stops the endpoints, so none is started behind its back.</summary>
    public async Task PreStop(IBus bus)
    {
        Task[] pending;
        lock (_lock)
        {
            _stopping = true;
            _running?.Cancel();
            _running = null;
            pending = [_loop, .. _down.Values.Select(e => e.Recovery)];
            foreach (var endpoint in _down.Values)
            {
                // The stop ends MassTransit's own retries too, and its next start skips the endpoint.
                endpoint.NeedsRestart = true;
            }
        }

        try
        {
            await Task.WhenAll(pending).WaitAsync(RoundTimeout, _time).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // A stop waits for a long-running consumer. Nothing is started after the cancellation, so the bus may go on.
        }
    }

    public Task PostStop(IBus bus) => Task.CompletedTask;

    public Task StopFaulted(IBus bus, Exception exception) => Task.CompletedTask;

    public Task Ready(ReceiveEndpointReady ready)
    {
        DownEndpoint? endpoint;
        lock (_lock)
        {
            if (!_down.Remove(ready.ReceiveEndpoint, out endpoint) || !endpoint.GivenUp)
            {
                return Task.CompletedTask;
            }

            _metrics.Recovered(endpoint.Name);
        }

        _logger.LogInformation("Receive endpoint recovered: {EndpointName} after {Duration}", endpoint.Name,
            _time.GetElapsedTime(endpoint.GivenUpSince));
        return Task.CompletedTask;
    }

    public Task Faulted(ReceiveEndpointFaulted faulted)
    {
        var givenUp = IsGivenUp(faulted.Exception);
        DownEndpoint? endpoint;
        lock (_lock)
        {
            // The stop of a removed endpoint can still report a login that was under way.
            if (_removed.TryGetValue(faulted.ReceiveEndpoint, out _))
            {
                return Task.CompletedTask;
            }

            if (!_down.TryGetValue(faulted.ReceiveEndpoint, out endpoint))
            {
                endpoint = new DownEndpoint(faulted.ReceiveEndpoint,
                    EndpointRecoveryMetrics.GetEndpointName(faulted.InputAddress));
                _down.Add(faulted.ReceiveEndpoint, endpoint);
            }

            endpoint.NeedsRestart |= givenUp || _stopping;
            if (endpoint.GivenUp == givenUp || endpoint is { GivenUp: true, NeedsRestart: true })
            {
                EnsureLoop();
                return Task.CompletedTask;
            }

            endpoint.GivenUp = givenUp;
            if (givenUp)
            {
                endpoint.GivenUpSince = _time.GetTimestamp();
                _metrics.Faulted(endpoint.Name);
                EnsureLoop();
            }
            else
            {
                _metrics.Removed(endpoint.Name);
            }
        }

        var reason = faulted.Exception?.GetBaseException().Message;
        if (givenUp)
        {
            // Once per outage and endpoint. Alerts match the text in front of the name: keep it.
            _logger.LogError("Receive endpoint faulted: {EndpointName} ({Reason})", endpoint.Name, reason);
        }
        else
        {
            // Restarted, and the login works, but for example another replica holds its exclusive queue.
            _logger.LogInformation("Receive endpoint is retried by MassTransit again: {EndpointName} ({Reason})",
                endpoint.Name, reason);
        }

        return Task.CompletedTask;
    }

    public Task Completed(ReceiveEndpointCompleted completed) => Task.CompletedTask;

    public Task Stopping(ReceiveEndpointStopping stopping) => Task.CompletedTask;

    /// <summary>
    ///     The endpoint is being removed on purpose: never start it again. Returns when a recovery that was under way has
    ///     ended, so that the caller's stop is the last one.
    /// </summary>
    public async Task ForgetAsync(IReceiveEndpoint receiveEndpoint, CancellationToken cancellationToken)
    {
        DownEndpoint? endpoint;
        lock (_lock)
        {
            _removed.AddOrUpdate(receiveEndpoint, null);
            if (!_down.Remove(receiveEndpoint, out endpoint))
            {
                return;
            }

            if (endpoint.GivenUp)
            {
                _metrics.Removed(endpoint.Name);
            }

            endpoint.Cancel();
        }

        await endpoint.Recovery.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    public void Dispose()
    {
        lock (_lock)
        {
            _stopping = true;
            _running?.Cancel();
            _running = null;
        }

        _metrics.Dispose();
    }

    /// <summary>
    ///     Whether MassTransit ends the receive loop after this fault: its retry policy has exactly one exclusion, the
    ///     refused login. Every other fault is retried by MassTransit itself.
    /// </summary>
    internal static bool IsGivenUp(Exception? exception) =>
        exception is ConnectionException { IsTransient: false } ||
        exception?.GetBaseException() is AuthenticationFailureException;

    /// <summary>Pause before a round: 5 s, doubled per round up to 60 s, shortened by up to a quarter at random.</summary>
    internal static TimeSpan GetPause(int round, double random)
    {
        var pause = round >= 4 ? MaximumPause : InitialPause * (1 << round);
        return pause * (1 - random / 4);
    }

    private static async Task CheckLoginAsync(RabbitMqTransportOptions options, CancellationToken cancellationToken)
    {
        var factory = BrokerConnectionFactory.Create(options, "octo-eventhub-login-check");
        factory.AutomaticRecoveryEnabled = false;
        await using var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <summary>Call with the lock held.</summary>
    private void EnsureLoop()
    {
        if (_loopActive || _running == null || !_down.Values.Any(NeedsCare))
        {
            return;
        }

        _loopActive = true;
        var cancellationToken = _running.Token;
        _loop = Task.Run(() => RunAsync(cancellationToken), CancellationToken.None);
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        try
        {
            for (var round = 0; HasWork(); round++)
            {
                await Task.Delay(GetPause(round, Random.Shared.NextDouble()), _time, cancellationToken)
                    .ConfigureAwait(false);
                var waiting = CountEndpointsToRestart();
                if (waiting == 0 || !await IsLoginAcceptedAsync(waiting, cancellationToken).ConfigureAwait(false))
                {
                    continue;
                }

                await RestartAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            lock (_lock)
            {
                _loopActive = false;
            }
        }
    }

    /// <summary>False ends the loop; in the same lock, so that a fault right after it starts a new one.</summary>
    private bool HasWork()
    {
        lock (_lock)
        {
            return _loopActive = _down.Values.Any(NeedsCare);
        }
    }

    /// <summary>A restarted endpoint keeps the loop and its pauses until it is ready or MassTransit retries it.</summary>
    private static bool NeedsCare(DownEndpoint endpoint) => endpoint.NeedsRestart || endpoint.GivenUp;

    private static bool CanRestart(DownEndpoint endpoint) => endpoint.NeedsRestart && endpoint.Recovery.IsCompleted;

    private int CountEndpointsToRestart()
    {
        lock (_lock)
        {
            return _down.Values.Count(CanRestart);
        }
    }

    private async Task<bool> IsLoginAcceptedAsync(int waiting, CancellationToken cancellationToken)
    {
        try
        {
            await _checkLogin(cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (Exception e)
        {
            // The client wraps a canceled login in an exception of its own; it must not reach the stop of the bus.
            cancellationToken.ThrowIfCancellationRequested();
            _logger.LogWarning("Broker login still fails, {EndpointCount} receive endpoints wait for it: {Reason}",
                waiting, e.GetBaseException().Message);
            return false;
        }
    }

    private async Task RestartAsync(CancellationToken cancellationToken)
    {
        List<Task> recoveries = [];
        lock (_lock)
        {
            foreach (var endpoint in _down.Values.Where(CanRestart))
            {
                // Each endpoint on its own: one that waits for a long-running consumer does not hold up the others.
                endpoint.Recovery = Task.Run(() => RestartAsync(endpoint, cancellationToken), CancellationToken.None);
                recoveries.Add(endpoint.Recovery);
            }
        }

        try
        {
            await Task.WhenAll(recoveries).WaitAsync(RoundTimeout, _time, cancellationToken).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            // The rest goes on in the background; the next round leaves it alone until it has ended.
        }
    }

    private async Task RestartAsync(DownEndpoint endpoint, CancellationToken busStopping)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(busStopping, endpoint.Removed);
        try
        {
            await endpoint.Endpoint.Stop(cancellation.Token).ConfigureAwait(false);

            lock (_lock)
            {
                // Removal and bus stop cancel under the same lock: nothing is started after them.
                if (cancellation.IsCancellationRequested)
                {
                    return;
                }

                endpoint.NeedsRestart = false;
                var handle = endpoint.Endpoint.Start(CancellationToken.None);

                // The outcome comes as Ready or Faulted; here the exception is only observed.
                _ = handle.Ready.ContinueWith(t => _ = t.Exception, CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            // For example the stop failed: the attempts go on.
            lock (_lock)
            {
                endpoint.NeedsRestart = true;
            }

            _logger.LogWarning("Receive endpoint could not be restarted yet: {EndpointName} ({Reason})", endpoint.Name,
                e.GetBaseException().Message);
        }
    }

    private sealed class DownEndpoint(IReceiveEndpoint endpoint, string name)
    {
        private readonly CancellationTokenSource _removed = new();

        public IReceiveEndpoint Endpoint { get; } = endpoint;

        public string Name { get; } = name;

        /// <summary>MassTransit ended the receive loop; nobody but the supervisor starts the endpoint again.</summary>
        public bool GivenUp { get; set; }

        public long GivenUpSince { get; set; }

        public bool NeedsRestart { get; set; }

        public Task Recovery { get; set; } = Task.CompletedTask;

        public CancellationToken Removed => _removed.Token;

        public void Cancel() => _removed.Cancel();
    }
}
