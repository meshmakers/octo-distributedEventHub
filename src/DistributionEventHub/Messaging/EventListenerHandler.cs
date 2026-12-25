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
internal sealed class EventListenerHandler<TMessage>(
    string queueName,
    Func<object, CancellationToken, Task> handler,
    Func<object, Exception, Task> moveToErrorQueue,
    ILogger logger,
    IReadOnlyList<TimeSpan>? retryIntervals = null) : MessageHandler<TMessage>
    where TMessage : class
{
    internal static readonly IReadOnlyList<TimeSpan> DefaultRetryIntervals =
        [TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)];

    private readonly IReadOnlyList<TimeSpan> _retryIntervals = retryIntervals ?? DefaultRetryIntervals;

    protected override async Task HandleAsync(TMessage message, MessageContext context,
        CancellationToken cancellation)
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
}
