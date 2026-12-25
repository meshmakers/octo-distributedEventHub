namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>What the health check of the event hub reads from the event host.</summary>
internal interface IEventEndpointStates
{
    /// <summary>The broker problem (unreachable, login refused) that stops the endpoints, or null.</summary>
    string? BrokerProblem { get; }

    /// <summary>The receive endpoints registered now and whether each of them receives.</summary>
    IReadOnlyList<(string Name, bool Running)> GetEndpointStates();
}

/// <summary>The part of the event host (broadcast and routed events) that the hub service and control use.</summary>
internal interface IEventMessaging
{
    Task StartAsync(CancellationToken cancellationToken);

    Task StopAsync(CancellationToken cancellationToken);

    Task SendToExchangeAsync(string exchangeName, string exchangeType, string? routingKey, object message,
        CancellationToken cancellationToken);

    Task SendToQueueAsync(string queueName, object message, CancellationToken cancellationToken);

    ListenerRegistration Register(ListenerSpec spec);

    Task RemoveAsync(ListenerRegistration registration, CancellationToken cancellationToken);

    Task WaitUntilReadyAsync(ListenerRegistration registration, CancellationToken cancellationToken);

    Task<uint?> GetPendingMessageCountAsync(string queueName, CancellationToken cancellationToken);
}
