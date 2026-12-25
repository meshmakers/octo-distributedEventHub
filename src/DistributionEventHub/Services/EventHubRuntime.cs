using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Work that runs around the command endpoints of the event hub: after they started and before they stop. It
///     replaces the bus observers of MassTransit (AB#11755), which ran at the same points of the bus.
/// </summary>
internal interface IEventHubLifecycleHook
{
    /// <summary>Runs after the command host started (every endpoint made its first attempt to consume).</summary>
    Task OnCommandsStartedAsync(CancellationToken cancellationToken);

    /// <summary>Runs before the command host stops.</summary>
    Task OnCommandsStoppingAsync(CancellationToken cancellationToken);
}

/// <summary>
///     Starts and stops the parts of the event hub in one order: the event host, the schedulers (they register their
///     endpoints on the command host), the command host, then the lifecycle hooks; a stop runs the other way round.
///     The automatic start of the service host (<see cref="StartEventsAsync" />) starts the event host only, as the
///     automatic start of the bus did; command consumers, schedulers and lifecycle hooks start with
///     <see cref="IEventHubControl.StartAsync" /> (<see cref="StartAsync" />), after the service's own initialisation
///     (AB#11755). One instance per container, so that neither can start anything twice.
/// </summary>
internal sealed class EventHubRuntime(IEventMessaging events, CommandConsumerHost commands,
    IEnumerable<ISchedulerHost> schedulers, IEnumerable<IEventHubLifecycleHook> hooks)
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private bool _eventsStarted;
    private bool _commandsStarted;
    private string? _startFailure;

    /// <summary>
    ///     Cancelled by <see cref="StopAsync" /> before it waits for the gate: a start that waits for a broker that cannot
    ///     be reached holds the gate for as long as the transport retries (Wolverine: 20 tries, 5 s apart), and the stop
    ///     must not wait behind it (AB#11755). Replaced by a new one for the starts that follow the stop.
    /// </summary>
    private CancellationTokenSource _stopSignal = new();

    /// <summary>True between a start of the event host and the next stop.</summary>
    public bool IsStarted => Volatile.Read(ref _eventsStarted);

    /// <summary>True between <see cref="StartAsync" /> and the next stop: command consumers, schedulers and hooks run.</summary>
    public bool CommandsStarted => Volatile.Read(ref _commandsStarted);

    /// <summary>
    ///     The message of the last start that failed; <c>null</c> after a <see cref="StartAsync" /> that succeeded. A stop
    ///     does not clear it: a failed start stays visible across the stop until a start succeeds (AB#11755).
    /// </summary>
    public string? StartFailure => Volatile.Read(ref _startFailure);

    /// <summary>The automatic start of the service host: the event host only.</summary>
    public async Task StartEventsAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken,
            Volatile.Read(ref _stopSignal).Token);
        cancellationToken = linked.Token;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await StartEventsLockedAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    /// <summary>The start of <see cref="IEventHubControl.StartAsync" />: everything, once.</summary>
    public async Task StartAsync(CancellationToken cancellationToken)
    {
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken,
            Volatile.Read(ref _stopSignal).Token);
        cancellationToken = linked.Token;
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await StartEventsLockedAsync(cancellationToken).ConfigureAwait(false);
            if (_commandsStarted)
            {
                return;
            }

            try
            {
                foreach (var scheduler in schedulers)
                {
                    await scheduler.StartAsync(cancellationToken).ConfigureAwait(false);
                }

                await commands.StartAsync(cancellationToken).ConfigureAwait(false);
                Volatile.Write(ref _commandsStarted, true);
                foreach (var hook in hooks)
                {
                    await hook.OnCommandsStartedAsync(cancellationToken).ConfigureAwait(false);
                }

                Volatile.Write(ref _startFailure, null);
            }
            catch (Exception e) when (e is not OperationCanceledException)
            {
                // Recorded for the health check, so that a start that failed can be told from one that did not happen.
                Volatile.Write(ref _startFailure, e.GetType().Name + ": " + e.Message);
                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task StartEventsLockedAsync(CancellationToken cancellationToken)
    {
        if (_eventsStarted)
        {
            return;
        }

        try
        {
            await events.StartAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OperationCanceledException)
        {
            Volatile.Write(ref _startFailure, e.GetType().Name + ": " + e.Message);
            throw;
        }

        Volatile.Write(ref _eventsStarted, true);
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        // A start that is still waiting for the broker ends first (see _stopSignal).
        await Interlocked.Exchange(ref _stopSignal, new CancellationTokenSource()).CancelAsync().ConfigureAwait(false);
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var commandsStarted = _commandsStarted;
            Volatile.Write(ref _eventsStarted, false);
            Volatile.Write(ref _commandsStarted, false);
            List<Exception>? failures = null;
            if (commandsStarted)
            {
                foreach (var hook in hooks)
                {
                    try
                    {
                        await hook.OnCommandsStoppingAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (Exception e) when (e is not OperationCanceledException)
                    {
                        (failures ??= []).Add(e);
                    }
                }
            }

            try
            {
                if (commandsStarted)
                {
                    foreach (var scheduler in schedulers)
                    {
                        await scheduler.StopAsync(cancellationToken).ConfigureAwait(false);
                    }

                    await commands.StopAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                await events.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            if (failures != null)
            {
                throw new AggregateException("Stopping the event hub hooks failed.", failures);
            }
        }
        finally
        {
            _gate.Release();
        }
    }
}
