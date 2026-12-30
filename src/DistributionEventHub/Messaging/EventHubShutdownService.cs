using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     Ends the event hub with the service host, before the service's container is disposed. Registered by
///     every <c>AddDistributionEventHub</c>, also with the manual start, whose callers do not stop the hub themselves.
/// </summary>
/// <remarks>
///     <list type="bullet">
///         <item>
///             <see cref="StoppingAsync" /> (the host begins to shut down) marks the hub as stopping: from then on a message
///             whose handler fails because the container is gone is handed back to the broker, not moved to the error
///             queue.
///         </item>
///         <item>
///             <see cref="StoppedAsync" /> runs after the <c>StopAsync</c> of every hosted service, so the messages they send
///             while they stop (for example <c>CkMethodHandlerWithdrawn</c>) are still sent and received. It stops the hub:
///             the receive endpoints end while the container still exists, so no handler runs into a disposed
///             <see cref="IServiceProvider" />.
///         </item>
///     </list>
///     A second stop (the automatic start's hosted service stopped it already) does nothing.
/// </remarks>
internal sealed class EventHubShutdownService(
    EventHubRuntime runtime,
    WolverineMessagingHost events,
    ILogger<EventHubShutdownService> logger) : IHostedLifecycleService
{
    public Task StartingAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StartedAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public Task StoppingAsync(CancellationToken cancellationToken)
    {
        events.MarkStopping();
        return Task.CompletedTask;
    }

    public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

    public async Task StoppedAsync(CancellationToken cancellationToken)
    {
        try
        {
            await runtime.StopAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (Exception e) when (e is not OutOfMemoryException)
        {
            // The container disposes the hub afterwards in any case.
            logger.LogWarning(e, "Stopping the event hub with the service host failed");
        }
    }
}
