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
///     One instance per container, so that the hosted service of the automatic start and an explicit
///     <see cref="IEventHubControl.StartAsync" /> of the service cannot start anything twice.
/// </summary>
internal sealed class EventHubRuntime(IEventMessaging events, CommandConsumerHost commands,
    IEnumerable<ISchedulerHost> schedulers, IEnumerable<IEventHubLifecycleHook> hooks)
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private bool _started;

    /// <summary>True between a start and the next stop.</summary>
    public bool IsStarted => Volatile.Read(ref _started);

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_started)
            {
                return;
            }

            await events.StartAsync(cancellationToken).ConfigureAwait(false);
            foreach (var scheduler in schedulers)
            {
                await scheduler.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            await commands.StartAsync(cancellationToken).ConfigureAwait(false);
            Volatile.Write(ref _started, true);
            foreach (var hook in hooks)
            {
                await hook.OnCommandsStartedAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            Volatile.Write(ref _started, false);
            List<Exception>? failures = null;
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

            try
            {
                foreach (var scheduler in schedulers)
                {
                    await scheduler.StopAsync(cancellationToken).ConfigureAwait(false);
                }

                await commands.StopAsync(cancellationToken).ConfigureAwait(false);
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
