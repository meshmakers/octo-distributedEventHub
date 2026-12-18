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
/// </remarks>
internal sealed class EndpointRecoverySupervisor : IReceiveEndpointObserver, IBusObserver, IDisposable
{
    internal static readonly TimeSpan InitialPause = TimeSpan.FromSeconds(5);
    internal static readonly TimeSpan MaximumPause = TimeSpan.FromSeconds(60);

    /// <summary>How long a round waits for its endpoints before the next one may start for the others.</summary>
    private static readonly TimeSpan RoundTimeout = TimeSpan.FromSeconds(30);

    private readonly Lock _lock = new();
    private readonly Dictionary<IReceiveEndpoint, FaultedEndpoint> _faulted = new(ReferenceEqualityComparer.Instance);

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
                return _faulted.Values.Select(e => e.Name).Order(StringComparer.Ordinal).ToList();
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
            pending = [_loop, .. _faulted.Values.Select(e => e.Recovery)];
            foreach (var endpoint in _faulted.Values)
            {
                _metrics.Removed(endpoint.Name);
            }

            _faulted.Clear();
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
        FaultedEndpoint? endpoint;
        lock (_lock)
        {
            if (!_faulted.Remove(ready.ReceiveEndpoint, out endpoint))
            {
                return Task.CompletedTask;
            }

            _metrics.Recovered(endpoint.Name);
        }

        _logger.LogInformation("Receive endpoint recovered: {EndpointName} after {Duration}", endpoint.Name,
            _time.GetElapsedTime(endpoint.FaultedSince));
        return Task.CompletedTask;
    }

    public Task Faulted(ReceiveEndpointFaulted faulted)
    {
        if (!IsGivenUp(faulted.Exception))
        {
            return Task.CompletedTask;
        }

        string name;
        lock (_lock)
        {
            // The stop of a removed endpoint can still report a login that was under way.
            if (_stopping || _removed.TryGetValue(faulted.ReceiveEndpoint, out _))
            {
                return Task.CompletedTask;
            }

            if (_faulted.TryGetValue(faulted.ReceiveEndpoint, out var known))
            {
                known.NeedsRestart = true;
                EnsureLoop();
                return Task.CompletedTask;
            }

            name = EndpointRecoveryMetrics.GetEndpointName(faulted.InputAddress);
            _faulted.Add(faulted.ReceiveEndpoint,
                new FaultedEndpoint(faulted.ReceiveEndpoint, name, _time.GetTimestamp()) { NeedsRestart = true });
            _metrics.Faulted(name);
            EnsureLoop();
        }

        // Once per outage and endpoint. Alerts match the text in front of the name: keep it.
        _logger.LogError("Receive endpoint faulted: {EndpointName} ({Reason})", name,
            faulted.Exception?.GetBaseException().Message);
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
        FaultedEndpoint? endpoint;
        lock (_lock)
        {
            _removed.AddOrUpdate(receiveEndpoint, null);
            if (!_faulted.Remove(receiveEndpoint, out endpoint))
            {
                return;
            }

            _metrics.Removed(endpoint.Name);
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
        if (_loopActive || _running == null || _faulted.Count == 0)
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
                if (GetEndpointsToRestart().Count == 0 || !await IsLoginAcceptedAsync(cancellationToken).ConfigureAwait(false))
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
            return _loopActive = _faulted.Values.Any(e => e.NeedsRestart || !e.Recovery.IsCompleted);
        }
    }

    private List<FaultedEndpoint> GetEndpointsToRestart()
    {
        lock (_lock)
        {
            return _faulted.Values.Where(e => e.NeedsRestart && e.Recovery.IsCompleted).ToList();
        }
    }

    private async Task<bool> IsLoginAcceptedAsync(CancellationToken cancellationToken)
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
                FaultedEndpoints.Count, e.GetBaseException().Message);
            return false;
        }
    }

    private async Task RestartAsync(CancellationToken cancellationToken)
    {
        List<Task> recoveries = [];
        lock (_lock)
        {
            foreach (var endpoint in _faulted.Values.Where(e => e.NeedsRestart && e.Recovery.IsCompleted))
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

    private async Task RestartAsync(FaultedEndpoint endpoint, CancellationToken busStopping)
    {
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(busStopping, endpoint.Removed);
        try
        {
            await endpoint.Endpoint.Stop(cancellation.Token).ConfigureAwait(false);

            ReceiveEndpointHandle handle;
            lock (_lock)
            {
                // Removal and bus stop cancel under the same lock: nothing is started after them.
                if (cancellation.IsCancellationRequested)
                {
                    return;
                }

                endpoint.NeedsRestart = false;
                handle = endpoint.Endpoint.Start(CancellationToken.None);
            }

            // Observed also when the wait below is canceled and the start fails afterwards.
            _ = handle.Ready.ContinueWith(t => _ = t.Exception, CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            await handle.Ready.WaitAsync(cancellation.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
        {
        }
        catch (Exception e)
        {
            // A refused login is reported by Faulted as well; anything else must not end the attempts either.
            lock (_lock)
            {
                endpoint.NeedsRestart = true;
            }

            _logger.LogWarning("Receive endpoint could not be restarted yet: {EndpointName} ({Reason})", endpoint.Name,
                e.GetBaseException().Message);
        }
    }

    private sealed class FaultedEndpoint(IReceiveEndpoint endpoint, string name, long faultedSince)
    {
        private readonly CancellationTokenSource _removed = new();

        public IReceiveEndpoint Endpoint { get; } = endpoint;

        public string Name { get; } = name;

        public long FaultedSince { get; } = faultedSince;

        public bool NeedsRestart { get; set; }

        public Task Recovery { get; set; } = Task.CompletedTask;

        public CancellationToken Removed => _removed.Token;

        public void Cancel() => _removed.Cancel();
    }
}
