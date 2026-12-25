using Microsoft.Extensions.Logging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Runs the <see cref="LegacyCommandBridge" />s of all DI-registered, migrating command consumers for as long as
///     the command host runs (AB#6909). One hook owns every bridge of a configuration, so that every migrated command
///     gets its bridge (AB#8368).
/// </summary>
internal sealed class LegacyCommandBridgeHook(
    IReadOnlyCollection<Func<LegacyCommandBridge>> bridgeFactories) : IEventHubLifecycleHook
{
    private List<LegacyCommandBridge>? _bridges;

    /// <summary>The number of bridges this hook starts (one per migrated command).</summary>
    internal int BridgeCount => bridgeFactories.Count;

    public Task OnCommandsStartedAsync(CancellationToken cancellationToken)
    {
        // Assigned first so that the stop disposes the bridges already started if a later factory throws.
        var bridges = new List<LegacyCommandBridge>(bridgeFactories.Count);
        _bridges = bridges;
        foreach (var factory in bridgeFactories)
        {
            var bridge = factory();
            bridges.Add(bridge);
            bridge.Start();
        }

        return Task.CompletedTask;
    }

    public async Task OnCommandsStoppingAsync(CancellationToken cancellationToken)
    {
        var bridges = _bridges;
        _bridges = null;
        if (bridges == null)
        {
            return;
        }

        // Every bridge is stopped even if one of them fails; the failures are reported afterwards.
        List<Exception>? failures = null;
        foreach (var bridge in bridges)
        {
            try
            {
                await bridge.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception e)
            {
                (failures ??= []).Add(e);
            }
        }

        if (failures != null)
        {
            throw new AggregateException("Stopping the legacy command bridges failed.", failures);
        }
    }
}

/// <summary>
///     Logs the deprecation notice for the classic exclusive DI command consumers once the command host started
///     (AB#6909).
/// </summary>
internal sealed class LegacyCommandDeprecationHook(ILogger logger, IReadOnlyCollection<string> commandNames)
    : IEventHubLifecycleHook
{
    public Task OnCommandsStartedAsync(CancellationToken cancellationToken)
    {
        LegacyCommandDeprecation.WarnOnce(logger, commandNames);
        return Task.CompletedTask;
    }

    public Task OnCommandsStoppingAsync(CancellationToken cancellationToken) => Task.CompletedTask;
}
