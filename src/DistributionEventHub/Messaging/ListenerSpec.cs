namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>An exchange a queue is bound to.</summary>
internal sealed record ExchangeBinding(string ExchangeName, string ExchangeType, string RoutingKey = "");

/// <summary>
///     What a receive endpoint declares on the broker and how its messages are handled. The topology is the one the
///     MassTransit endpoints of earlier versions declared: a queue, an exchange of the same name bound to it, and the
///     exchanges of the consumed message types.
/// </summary>
internal sealed class ListenerSpec
{
    public required string QueueName { get; init; }

    public required Type MessageType { get; init; }

    public bool Durable { get; init; } = true;

    public bool AutoDelete { get; init; }

    public bool Exclusive { get; init; }

    /// <summary>The queue is deleted after it was unused for this long (<c>x-expires</c>), as MassTransit's temporary endpoints.</summary>
    public TimeSpan? ExpiresAfter { get; init; }

    public int? PrefetchCount { get; init; }

    public int? ConcurrentMessageLimit { get; init; }

    /// <summary>Declare the exchange named like the queue and bind it (how <c>queue:name</c> addresses are sent to).</summary>
    public bool DeclareQueueExchange { get; init; } = true;

    /// <summary>Exchanges the queue is bound to besides its own exchange.</summary>
    public IReadOnlyList<ExchangeBinding> Bindings { get; init; } = [];

    /// <summary>Handles one message. A thrown exception is retried and finally moved to the error queue.</summary>
    public required Func<object, CancellationToken, Task> Handler { get; init; }

    /// <summary>
    ///     Further message types the same queue receives (several consumers of one queue, as one MassTransit receive
    ///     endpoint served several consumers). Their exchanges are in <see cref="Bindings" />.
    /// </summary>
    public IReadOnlyList<ListenerMessageHandler> AdditionalHandlers { get; init; } = [];

    /// <summary>Every message type of the queue with its handler, the first one being <see cref="MessageType" />.</summary>
    public IEnumerable<ListenerMessageHandler> AllHandlers =>
        new[] { new ListenerMessageHandler(MessageType, Handler) }.Concat(AdditionalHandlers);

    /// <summary>
    ///     Adds the message type of <paramref name="other" />, declared for the same queue, to this spec: its handler and
    ///     the bindings this spec lacks. The queue settings of this (first) spec stay.
    /// </summary>
    public ListenerSpec Merge(ListenerSpec other)
    {
        // Two consumers of one message type on one queue (a service's own consumer and the shared infrastructure
        // consumer) both receive every message, as with MassTransit: their handlers are chained; a failure of either
        // fails the message and the retry runs both again.
        var mine = AllHandlers.ToList();
        var merged = new List<ListenerMessageHandler>();
        foreach (var handler in mine)
        {
            var sameType = other.AllHandlers.Where(h => h.MessageType == handler.MessageType).ToList();
            merged.Add(sameType.Count == 0
                ? handler
                : handler with { Handler = Chain(handler.Handler, sameType.Select(h => h.Handler).ToList()) });
        }

        merged.AddRange(other.AllHandlers.Where(h => mine.All(m => m.MessageType != h.MessageType)));

        return new ListenerSpec
        {
            QueueName = QueueName,
            MessageType = MessageType,
            Durable = Durable,
            AutoDelete = AutoDelete,
            Exclusive = Exclusive,
            ExpiresAfter = ExpiresAfter,
            PrefetchCount = PrefetchCount,
            ConcurrentMessageLimit = ConcurrentMessageLimit,
            DeclareQueueExchange = DeclareQueueExchange,
            Bindings = Bindings.Concat(other.Bindings.Where(b => !Bindings.Contains(b))).ToList(),
            Handler = merged[0].Handler,
            AdditionalHandlers = merged.Skip(1).ToList()
        };
    }

    private static Func<object, CancellationToken, Task> Chain(
        Func<object, CancellationToken, Task> first, IReadOnlyList<Func<object, CancellationToken, Task>> more) =>
        async (message, ct) =>
        {
            // Every consumer sees the message, as when MassTransit ran them side by side; failures surface together.
            var failures = new List<Exception>();
            foreach (var handler in new[] { first }.Concat(more))
            {
                try
                {
                    await handler(message, ct).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    failures.Add(ex);
                }
            }

            if (failures.Count == 1)
            {
                System.Runtime.ExceptionServices.ExceptionDispatchInfo.Capture(failures[0]).Throw();
            }

            if (failures.Count > 1)
            {
                throw new AggregateException(failures);
            }
        };
}

/// <summary>The handler of one message type received on a queue.</summary>
internal sealed record ListenerMessageHandler(Type MessageType, Func<object, CancellationToken, Task> Handler);
