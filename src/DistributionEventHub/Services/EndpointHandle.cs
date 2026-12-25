using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
/// Wraps a MassTransit endpoint handle with a timeout on dispose to prevent
/// indefinite hangs when in-flight consumers are stuck.
/// </summary>
public class EndpointHandle : IAsyncDisposable
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(30);

    private readonly HostReceiveEndpointHandle? _handle;
    private readonly IEventMessaging? _events;
    private readonly ListenerRegistration? _registration;
    private readonly IAsyncDisposable? _companion;
    private readonly EndpointRecoverySupervisor? _recovery;
    private readonly CommandConsumerHost? _commands;
    private readonly CommandEndpoint? _commandEndpoint;

    /// <summary>
    ///     Wraps a MassTransit endpoint handle.
    /// </summary>
    /// <param name="handle">Handle to the endpoint</param>
    public EndpointHandle(HostReceiveEndpointHandle handle) : this(handle, null)
    {
    }

    /// <summary>A receive endpoint of the event host (Wolverine).</summary>
    internal EndpointHandle(IEventMessaging events, ListenerRegistration registration)
    {
        _events = events;
        _registration = registration;
    }

    /// <summary>A command endpoint of the command consumer host, with a helper that lives as long as the endpoint.</summary>
    internal EndpointHandle(CommandConsumerHost commands, CommandEndpoint endpoint, IAsyncDisposable? companion)
    {
        _commands = commands;
        _commandEndpoint = endpoint;
        _companion = companion;
    }

    /// <summary>
    ///     Wraps a MassTransit endpoint handle together with a helper that lives as long as the endpoint
    ///     (the legacy command bridge of a migrated command, AB#6909).
    /// </summary>
    /// <param name="handle">Handle to the endpoint</param>
    /// <param name="companion">Disposed with the endpoint</param>
    /// <param name="recovery">Told about the removal, so that it does not start the endpoint again</param>
    internal EndpointHandle(HostReceiveEndpointHandle handle, IAsyncDisposable? companion,
        EndpointRecoverySupervisor? recovery = null)
    {
        _recovery = recovery;
        _handle = handle;
        _companion = companion;
    }

    /// <summary>
    ///     Completes when the endpoint has started and its queue, exchange and bindings exist on the broker,
    ///     i.e. when messages sent to it are routable. Await it before announcing the endpoint to other services.
    /// </summary>
    /// <param name="cancellationToken">Cancels the wait (not the endpoint)</param>
    public async Task WaitUntilReadyAsync(CancellationToken cancellationToken = default)
    {
        if (_registration != null)
        {
            await _events!.WaitUntilReadyAsync(_registration, cancellationToken).ConfigureAwait(false);
            return;
        }

        if (_commandEndpoint != null)
        {
            await _commandEndpoint.Ready.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        await _handle!.Ready.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        using var cts = new CancellationTokenSource(StopTimeout);
        try
        {
            if (_registration != null)
            {
                await _events!.RemoveAsync(_registration, cts.Token).ConfigureAwait(false);
                return;
            }

            if (_commandEndpoint != null)
            {
                await _commands!.RemoveAsync(_commandEndpoint, cts.Token).ConfigureAwait(false);
                return;
            }

            await ForgetRecoveryAsync(cts.Token).ConfigureAwait(false);
            await _handle!.StopAsync(cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Timeout expired waiting for in-flight consumers to complete.
            // Proceed with disposal to avoid blocking the shutdown.
        }
        finally
        {
            if (_companion != null)
            {
                await _companion.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task ForgetRecoveryAsync(CancellationToken cancellationToken)
    {
        if (_recovery == null)
        {
            return;
        }

        try
        {
            await _recovery.ForgetAsync(_handle!.ReceiveEndpoint, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            // Its stop still waits for a consumer. It starts nothing any more; the endpoint is removed all the same.
        }
    }
}
