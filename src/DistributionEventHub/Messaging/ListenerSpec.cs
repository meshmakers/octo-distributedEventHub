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
}
