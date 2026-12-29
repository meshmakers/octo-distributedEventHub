using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.Runtime;
using Wolverine.Runtime.Handlers;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>
///     The Wolverine handler of one receive endpoint. It runs the endpoint's handler in process with the retry of
///     earlier versions (after 1 s, 5 s and 15 s), then moves the message to the error queue of the endpoint and
///     acknowledges it, as the MassTransit endpoints did.
/// </summary>
/// <remarks>
///     A failure while the event hub stops (<paramref name="isStopping" />) because the service's container is already
///     disposed (<see cref="ObjectDisposedException" />) is no fault of the message: it is neither retried nor
///     moved to the error queue, but handed back to the broker (<see cref="ListenerShutdownException" />, requeued by the
///     error policy of the event host). The same exception outside a stop takes the normal retry and error-queue path.
/// </remarks>
internal sealed class EventListenerHandler<TMessage>(
    string queueName,
    Func<object, CancellationToken, Task> handler,
    Func<object, Exception, Task> moveToErrorQueue,
    ILogger logger,
    IReadOnlyList<TimeSpan>? retryIntervals = null,
    Func<bool>? isStopping = null,
    TimeSpan shutdownPause = default) : MessageHandler<TMessage>
    where TMessage : class
{
    internal static readonly IReadOnlyList<TimeSpan> DefaultRetryIntervals =
        [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)];

    private readonly IReadOnlyList<TimeSpan> _retryIntervals = retryIntervals ?? DefaultRetryIntervals;
    private readonly Func<bool> _isStopping = isStopping ?? (() => false);

    protected override Task HandleAsync(TMessage message, MessageContext context, CancellationToken cancellation) =>
        HandleMessageAsync(message, cancellation);

    /// <summary>The retry, error-queue and shutdown handling of one message (without Wolverine's context).</summary>
    internal async Task HandleMessageAsync(TMessage message, CancellationToken cancellation)
    {
        var attempt = 0;
        while (true)
        {
            try
            {
                await handler(message, cancellation).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (cancellation.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception e)
            {
                if (_isStopping() && IsDisposedContainer(e))
                {
                    logger.LogInformation(
                        "Handler of {Queue} could not run {MessageType}: the service is shutting down ({Reason}); " +
                        "the message is handed back to the broker", queueName, typeof(TMessage).Name, e.Message);
                    if (shutdownPause > TimeSpan.Zero)
                    {
                        // A listener that still runs gets the message back at once: the pause keeps it from spinning.
                        await Task.Delay(shutdownPause, cancellation).ConfigureAwait(false);
                    }

                    throw new ListenerShutdownException(queueName, e);
                }

                if (attempt < _retryIntervals.Count)
                {
                    logger.LogWarning(e,
                        "Handler of {Queue} failed for {MessageType} (attempt {Attempt}); retrying in {Delay}",
                        queueName, typeof(TMessage).Name, attempt + 1, _retryIntervals[attempt]);
                    await Task.Delay(_retryIntervals[attempt], cancellation).ConfigureAwait(false);
                    attempt++;
                    continue;
                }

                logger.LogError(e, "Handler of {Queue} faulted for {MessageType}; moving it to the error queue",
                    queueName, typeof(TMessage).Name);
                Activity.Current?.SetStatus(ActivityStatusCode.Error, e.Message);
                await moveToErrorQueue(message, e).ConfigureAwait(false);
                return;
            }
        }
    }

    /// <summary>An <see cref="ObjectDisposedException" /> in the exception, its inner or aggregated exceptions.</summary>
    internal static bool IsDisposedContainer(Exception exception)
    {
        var pending = new Stack<Exception>();
        pending.Push(exception);
        while (pending.Count > 0)
        {
            var current = pending.Pop();
            if (current is ObjectDisposedException)
            {
                return true;
            }

            if (current is AggregateException aggregate)
            {
                foreach (var inner in aggregate.InnerExceptions)
                {
                    pending.Push(inner);
                }
            }
            else if (current.InnerException is { } inner)
            {
                pending.Push(inner);
            }
        }

        return false;
    }
}

/// <summary>
///     A message that could not run because the service is shutting down. The event host's error policy
///     hands it back to the broker (requeue): another instance of a shared queue takes it, a per-instance queue goes away
///     with the process. It never reaches the error queue.
/// </summary>
internal sealed class ListenerShutdownException(string queueName, Exception inner)
    : Exception($"The handler of {queueName} could not run: the service is shutting down.", inner);
