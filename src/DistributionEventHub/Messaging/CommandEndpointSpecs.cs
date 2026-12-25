using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Meshmakers.Octo.Common.DistributionEventHub.Messaging;

/// <summary>The command endpoints of the hub: the classic exclusive one and the shared (competing-consumer) one.</summary>
internal static class CommandEndpointSpecs
{
    /// <summary>
    ///     Classic exclusive command queue (non-durable, auto-delete, exclusive: only one process at a time consumes it).
    ///     <paramref name="messageTopology" /> binds the message-type exchange as MassTransit's default consume topology
    ///     did; consumer-side settings of <paramref name="options" /> (prefetch, concurrency, fault suppression) apply.
    /// </summary>
    internal static CommandEndpointSpec Classic(string prefixedCommandName, Type messageType, string instancePrefix,
        bool messageTopology, CommandConsumerOptions? options, CommandEndpointHandler handler) => new()
    {
        QueueName = prefixedCommandName,
        MessageType = messageType,
        Durable = false,
        AutoDelete = true,
        Exclusive = true,
        PrefetchCount = options?.PrefetchCount,
        ConcurrentMessageLimit = options?.ConcurrentMessageLimit,
        SuppressFaults = options?.SuppressFaults ?? false,
        Bindings = messageTopology
            ? [new CommandBinding(MessageNaming.GetMessageExchangeName(instancePrefix, messageType))]
            : [],
        Handler = handler
    };

    /// <summary>
    ///     Shared (competing-consumer) command queue: durable and auto-delete (removed with its last consumer) but not
    ///     exclusive, bound to the stable send exchange the senders publish to (durable, not auto-delete, so a mandatory
    ///     send without a bound queue is returned in milliseconds instead of closing the channel with a 404).
    /// </summary>
    internal static CommandEndpointSpec Shared(string prefixedCommandName, string queueName, Type messageType,
        string instancePrefix, CommandConsumerOptions options, CommandEndpointHandler handler)
    {
        var bindings = new List<CommandBinding>
        {
            new(CacheCommon.GetSharedCommandSendExchangeName(prefixedCommandName))
        };
        if (options.ConfigureConsumeTopology)
        {
            bindings.Add(new CommandBinding(MessageNaming.GetMessageExchangeName(instancePrefix, messageType)));
        }

        return new CommandEndpointSpec
        {
            QueueName = queueName,
            MessageType = messageType,
            Durable = true,
            AutoDelete = true,
            Exclusive = false,
            PrefetchCount = options.PrefetchCount,
            ConcurrentMessageLimit = options.ConcurrentMessageLimit,
            SuppressFaults = options.SuppressFaults,
            Bindings = bindings,
            Handler = handler
        };
    }

    /// <summary>The handler of a delegate registration (<c>RegisterCommandConsumer</c>).</summary>
    internal static CommandEndpointHandler Delegate<TMessage>(ExecuteDeliveredCommandHandler<TMessage> handler)
        where TMessage : class =>
        (message, delivery, respond, _) => handler((TMessage)message, delivery, respond);

    /// <summary>The handler of a DI-registered consumer: a scope per message, as for the events.</summary>
    internal static CommandEndpointHandler Consumer<TConsumer, TMessage>(CommandEndpointRegistry registry)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class =>
        async (message, _, respond, _) =>
        {
            await using var scope = registry.Services.CreateAsyncScope();
            var loggerFactory = scope.ServiceProvider.GetRequiredService<ILoggerFactory>();
            loggerFactory.CreateLogger<TConsumer>()
                .LogInformation("Received message of type '{MessageType}'", typeof(TMessage).Name);
            var consumer = scope.ServiceProvider.GetRequiredService<TConsumer>();
            var eventHub = scope.ServiceProvider.GetRequiredService<IDistributionEventHubService>();
            await consumer.ConsumeAsync(new DistributedContext<TMessage>(
                loggerFactory.CreateLogger<DistributedContext<TMessage>>(), (TMessage)message, respond, eventHub))
                .ConfigureAwait(false);
        };
}
