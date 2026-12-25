using Meshmakers.Octo.Common.DistributionEventHub.Messaging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
/// Handle of a registered receive endpoint (event or command endpoint of the event hub), with a timeout on dispose
/// to prevent indefinite hangs when in-flight consumers are stuck.
/// </summary>
public class EndpointHandle : IAsyncDisposable
{
    private static readonly TimeSpan StopTimeout = TimeSpan.FromSeconds(30);

    private readonly IEventMessaging? _events;
    private readonly ListenerRegistration? _registration;
    private readonly IAsyncDisposable? _companion;
    private readonly CommandConsumerHost? _commands;
    private readonly CommandEndpoint? _commandEndpoint;

    /// <summary>For test doubles of <see cref="IEventHubControl" />: a handle that is bound to no endpoint.</summary>
    protected EndpointHandle()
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

    /// <summary>The name of the queue the endpoint receives from (with the instance prefix); <c>null</c> for a test double.</summary>
    public virtual string? QueueName => _registration?.Spec.QueueName ?? _commandEndpoint?.Name;

    /// <summary>
    ///     Completes when the endpoint has started and its queue, exchange and bindings exist on the broker,
    ///     i.e. when messages sent to it are routable. Await it before announcing the endpoint to other services.
    /// </summary>
    /// <param name="cancellationToken">Cancels the wait (not the endpoint)</param>
    public virtual async Task WaitUntilReadyAsync(CancellationToken cancellationToken = default)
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

        throw new InvalidOperationException("The endpoint handle is not bound to an endpoint.");
    }

    /// <inheritdoc />
    public virtual async ValueTask DisposeAsync()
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
}
