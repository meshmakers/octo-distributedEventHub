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
        if (AllHandlers.Any(h => h.MessageType == other.MessageType))
        {
            throw new InvalidOperationException(
                $"The queue {QueueName} has two consumers of {other.MessageType.FullName}.");
        }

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
            Handler = Handler,
            AdditionalHandlers = AdditionalHandlers.Concat(other.AllHandlers).ToList()
        };
    }
}

/// <summary>The handler of one message type received on a queue.</summary>
internal sealed record ListenerMessageHandler(Type MessageType, Func<object, CancellationToken, Task> Handler);
