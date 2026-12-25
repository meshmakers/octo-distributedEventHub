using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using MassTransit;
using MassTransit.RabbitMqTransport;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Represents the event hub control
/// </summary>
internal class EventHubControl(IBusControl busControl, IEventMessaging events, IBroadcastServiceAddress serviceAddress,
    ILogger<EventHubControl> logger, IOptions<BrokerTransportOptions> transportOptions,
    ILoggerFactory loggerFactory, CommandConsumerHost commands, IEnumerable<ISchedulerHost> schedulers)
    : IEventHubControl
{
    /// <summary>
    ///     The bus endpoint of MassTransit carries no consumer of its own since the command clients reply on their own
    ///     exchange (AB#11755). An idle endpoint does not notice a lost connection, so it neither reports a broker
    ///     outage nor gives up on a refused login before the bus stops: the next start of the bus then fails on it.
    ///     A handler keeps its consumer, and with it its health and the recovery supervisor's view, like any endpoint.
    /// </summary>
    private readonly ConnectHandle _busEndpointKeepAlive =
        busControl.ConnectHandler<IdleBusEndpointMarker>(_ => Task.CompletedTask);

    private sealed record IdleBusEndpointMarker;

    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        await busControl.StartAsync(cancellationToken).ConfigureAwait(false);
        await events.StartAsync(cancellationToken).ConfigureAwait(false);
        // The schedulers register their endpoints on the command host and start their Hangfire server first.
        foreach (var scheduler in schedulers)
        {
            await scheduler.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        await commands.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            foreach (var scheduler in schedulers)
            {
                await scheduler.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            await commands.StopAsync(cancellationToken).ConfigureAwait(false);
            await events.StopAsync(cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await busControl.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(string destinationAddress, Func<TMessage, Task> handler)
        where TMessage : class
    {
        var queueName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, destinationAddress);
        return RegisterEvent<TMessage>(queueName, durable: true, autoDelete: false, exclusive: false,
            consumeTopology: true, routing: null, handler: (message, _) => handler(message));
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(string destinationAddress,
        Func<TMessage, RoutedEventDeliveryContext, Task> handler, RoutedEventConsumerOptions options)
        where TMessage : class
    {
        options.Validate();

        var queueName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, destinationAddress);
        var coalescer = options.CoalescePendingMessages ? new PendingMessageCoalescer() : null;

        // Consumer-side settings only — no queue arguments, so an existing durable queue is reused
        // as declared (AB#5709: redeclaring it with x-max-length etc. would fail with
        // PRECONDITION_FAILED, and the producer side declares it as well).
        return RegisterEvent<TMessage>(queueName, durable: true, autoDelete: false, exclusive: false,
            consumeTopology: true, routing: null,
            handler: async (message, cancellationToken) =>
            {
                var deliveryContext = RoutedEventDeliveryContext.None;
                if (coalescer != null)
                {
                    var decision = await coalescer
                        .DecideAsync(() => events.GetPendingMessageCountAsync(queueName, cancellationToken))
                        .ConfigureAwait(false);
                    if (decision == null)
                    {
                        // Superseded by a newer message already waiting in the queue: acknowledge only.
                        return;
                    }

                    deliveryContext = decision;
                }

                await handler(message, deliveryContext).ConfigureAwait(false);
            },
            prefetchCount: options.EffectivePrefetchCount,
            concurrentMessageLimit: options.EffectiveConcurrentMessageLimit);
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(Func<TMessage, Task> handler)
        where TMessage : class
    {
        var queueName = MessageNaming.GetMessageExchangeName(serviceAddress.InstancePrefix, typeof(TMessage));
        return RegisterEvent<TMessage>(queueName, durable: true, autoDelete: false, exclusive: false,
            consumeTopology: true, routing: null, handler: (message, _) => handler(message));
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(string exchangeName, string routingKey,
        Func<TMessage, Task> handler) where TMessage : class
    {
        var prefixedExchangeName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, exchangeName);
        var sanitizedRoutingKey = routingKey.Replace(".", "-").Replace("#", "_").Replace("*", "_").Replace("/", "-").Replace("@", "-");
        var guidSuffix = Guid.NewGuid().ToString("N");
        var queueName = $"{prefixedExchangeName}-{sanitizedRoutingKey}-{guidSuffix}";
        // RabbitMQ queue names are limited to 255 bytes.
        if (queueName.Length > 255)
        {
            throw new ArgumentException(
                $"Resulting queue name exceeds the RabbitMQ limit of 255 characters " +
                $"(got {queueName.Length}). Shorten the exchange name or routing key.",
                nameof(routingKey));
        }

        return RegisterEvent<TMessage>(queueName, durable: false, autoDelete: true, exclusive: true,
            consumeTopology: false, routing: new ExchangeBinding(prefixedExchangeName, "topic", routingKey),
            handler: (message, _) => handler(message));
    }

    private EndpointHandle RegisterEvent<TMessage>(string queueName, bool durable, bool autoDelete, bool exclusive,
        bool consumeTopology, ExchangeBinding? routing, Func<TMessage, CancellationToken, Task> handler,
        int? prefetchCount = null, int? concurrentMessageLimit = null)
        where TMessage : class
    {
        var bindings = new List<ExchangeBinding>();
        var messageExchange = MessageNaming.GetMessageExchangeName(serviceAddress.InstancePrefix, typeof(TMessage));
        if (consumeTopology && messageExchange != queueName)
        {
            bindings.Add(new ExchangeBinding(messageExchange, "fanout"));
        }

        if (routing != null)
        {
            bindings.Add(routing);
        }

        var registration = events.Register(new ListenerSpec
        {
            QueueName = queueName,
            MessageType = typeof(TMessage),
            Durable = durable,
            AutoDelete = autoDelete,
            Exclusive = exclusive,
            PrefetchCount = prefetchCount,
            ConcurrentMessageLimit = concurrentMessageLimit,
            Bindings = bindings,
            Handler = (message, cancellationToken) => handler((TMessage)message, cancellationToken)
        });
        return new EndpointHandle(events, registration);
    }

    public EndpointHandle RegisterCommandConsumer<TMessage>(string commandName, ExecuteCommandHandler<TMessage> handler)
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(handler);
        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, commandName);
        LegacyCommandDeprecation.WarnOnce(logger, prefixedCommandName);
        // The classic registration keeps MassTransit's default consume topology: the message-type exchange is bound.
        var endpoint = commands.Register(CommandEndpointSpecs.Classic(prefixedCommandName, typeof(TMessage),
            serviceAddress.InstancePrefix, messageTopology: true, options: null,
            CommandEndpointSpecs.Delegate<TMessage>((message, _, respond) => handler(message, respond))));
        return new EndpointHandle(commands, endpoint, null);
    }

    public EndpointHandle RegisterCommandConsumer<TMessage>(string commandName, ExecuteCommandHandler<TMessage> handler,
        CommandConsumerOptions options) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(handler);
        return RegisterCommandConsumer<TMessage>(commandName, (message, _, respond) => handler(message, respond),
            options);
    }

    public EndpointHandle RegisterCommandConsumer<TMessage>(string commandName,
        ExecuteDeliveredCommandHandler<TMessage> handler, CommandConsumerOptions options) where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(handler);
        ArgumentNullException.ThrowIfNull(options);
        options.ValidateExclusiveByDesign(nameof(options));

        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, commandName);
        var endpointHandler = CommandEndpointSpecs.Delegate(handler);
        if (options.IsExclusiveByDesign)
        {
            // Exclusive by design (AB#8363): the classic exclusive topology, declared with a reason, so no deprecation
            // warning. Consumer-side settings of the options apply; they do not change the queue.
            logger.LogDebug("Command consumer '{Command}' is exclusive by design: {Reason}", prefixedCommandName,
                options.ExclusiveByDesignReason);
            return new EndpointHandle(commands, commands.Register(CommandEndpointSpecs.Classic(prefixedCommandName,
                typeof(TMessage), serviceAddress.InstancePrefix, messageTopology: false, options, endpointHandler)),
                null);
        }

        // A command name that the classic exclusive consumer serves (or served until now) gets a distinct queue
        // name, so old and new replicas can run side by side (AB#6909); CK method endpoints keep the plain name.
        var queueName = options.MigratesLegacyCommand
            ? CacheCommon.GetMigratedSharedCommandQueueName(prefixedCommandName)
            : prefixedCommandName;
        LegacyCommandBridge? bridge = options.MigratesLegacyCommand
            ? new LegacyCommandBridge(transportOptions.Value, prefixedCommandName, queueName,
                options.LegacyProbeInterval, loggerFactory.CreateLogger<LegacyCommandBridge>())
            : null;
        var endpoint = commands.Register(CommandEndpointSpecs.Shared(prefixedCommandName, queueName, typeof(TMessage),
            serviceAddress.InstancePrefix, options, endpointHandler));
        bridge?.Start();
        return new EndpointHandle(commands, endpoint, bridge);
    }
}
