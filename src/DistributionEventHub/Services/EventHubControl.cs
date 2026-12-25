using MassTransit;
using MassTransit.RabbitMqTransport;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Represents the event hub control
/// </summary>
internal class EventHubControl(IBusControl busControl, IEventMessaging events, IBroadcastServiceAddress serviceAddress,
    ILogger<EventHubControl> logger, IOptions<RabbitMqTransportOptions> transportOptions,
    ILoggerFactory loggerFactory, EndpointRecoverySupervisor? recovery = null) : IEventHubControl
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
    }

    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        try
        {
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
        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, commandName);
        LegacyCommandDeprecation.WarnOnce(logger, prefixedCommandName);
        var handle = busControl.ConnectReceiveEndpoint(prefixedCommandName,
            e =>
            {
                ConfigureClassicExclusiveQueue(e);
                e.Handler<TMessage>(CreateCommandHandler(handler));
            });

        return new EndpointHandle(handle, null, recovery);
    }

    /// <summary>
    ///     Classic exclusive command queue (<c>RegisterCommandConsumer(name, handler)</c>, and exclusive-by-design
    ///     registrations): only the queue flags, the consume topology stays at the MassTransit default.
    /// </summary>
    private static void ConfigureClassicExclusiveQueue(IReceiveEndpointConfigurator e)
    {
        if (e is IRabbitMqReceiveEndpointConfigurator rabbitConfigurator)
        {
            // Matches the request client's "exchange:...?temporary=true" declaration (else 406).
            // Note: MassTransit declares a non-durable auto-delete queue as EXCLUSIVE, so only one
            // process at a time can consume this command name.
            rabbitConfigurator.Durable = false;
            rabbitConfigurator.AutoDelete = true;
        }
    }

    /// <summary>
    ///     Exclusive by design (AB#8363): the classic exclusive topology, declared with a reason, so no deprecation
    ///     warning. Consumer-side settings of the options (prefetch, concurrency, fault suppression) apply; they do not
    ///     change the queue.
    /// </summary>
    private EndpointHandle RegisterExclusiveByDesignCommandConsumer<TMessage>(string prefixedCommandName,
        ExecuteDeliveredCommandHandler<TMessage> handler, CommandConsumerOptions options) where TMessage : class
    {
        logger.LogDebug("Command consumer '{Command}' is exclusive by design: {Reason}", prefixedCommandName,
            options.ExclusiveByDesignReason);
        var handle = busControl.ConnectReceiveEndpoint(prefixedCommandName,
            e =>
            {
                if (options.ConcurrentMessageLimit is { } concurrentMessageLimit)
                {
                    e.ConcurrentMessageLimit = concurrentMessageLimit;
                }

                if (options.SuppressFaults)
                {
                    e.DiscardFaultedMessages();
                    e.DiscardSkippedMessages();
                    e.PublishFaults = false;
                }

                ConfigureClassicExclusiveQueue(e);
                if (options.PrefetchCount is { } prefetchCount &&
                    e is IRabbitMqReceiveEndpointConfigurator rabbitConfigurator)
                {
                    rabbitConfigurator.PrefetchCount = prefetchCount;
                }

                e.Handler<TMessage>(CreateDeliveredCommandHandler(prefixedCommandName, handler,
                    options.SuppressFaults));
            });

        return new EndpointHandle(handle, null, recovery);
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
        if (options.IsExclusiveByDesign)
        {
            return RegisterExclusiveByDesignCommandConsumer(prefixedCommandName, handler, options);
        }

        var sendExchangeName = CacheCommon.GetSharedCommandSendExchangeName(prefixedCommandName);
        // A command name that the classic exclusive consumer serves (or served until now) gets a distinct queue
        // name, so old and new replicas can run side by side (AB#6909); CK method endpoints keep the plain name.
        var queueName = options.MigratesLegacyCommand
            ? CacheCommon.GetMigratedSharedCommandQueueName(prefixedCommandName)
            : prefixedCommandName;
        LegacyCommandBridge? bridge = options.MigratesLegacyCommand
            ? new LegacyCommandBridge(transportOptions.Value, prefixedCommandName, queueName,
                options.LegacyProbeInterval, loggerFactory.CreateLogger<LegacyCommandBridge>())
            : null;
        var handle = busControl.ConnectReceiveEndpoint(queueName,
            e =>
            {
                // Must stay false for CK method queues: otherwise a publish of TMessage would fan out to every
                // queue that consumes the message type.
                e.ConfigureConsumeTopology = options.ConfigureConsumeTopology;
                if (options.ConcurrentMessageLimit is { } concurrentMessageLimit)
                {
                    e.ConcurrentMessageLimit = concurrentMessageLimit;
                }

                if (options.SuppressFaults)
                {
                    // No _error / _skipped queue copies of sensitive payloads; no Fault<T> publish.
                    e.DiscardFaultedMessages();
                    e.DiscardSkippedMessages();
                    e.PublishFaults = false;
                }

                if (e is IRabbitMqReceiveEndpointConfigurator rabbitConfigurator)
                {
                    SharedCommandTopology.Configure(rabbitConfigurator, sendExchangeName, options.PrefetchCount);
                }

                e.Handler<TMessage>(CreateDeliveredCommandHandler(queueName, handler,
                    options.SuppressFaults));
            });

        bridge?.Start();
        return new EndpointHandle(handle, bridge, recovery);
    }

    private MessageHandler<TMessage> CreateDeliveredCommandHandler<TMessage>(string queueName,
        ExecuteDeliveredCommandHandler<TMessage> handler, bool suppressFaults) where TMessage : class
    {
        return async consumeContext =>
        {
            var delivery = new CommandDeliveryInfo(consumeContext.ReceiveContext.Redelivered,
                consumeContext.GetRetryAttempt(), consumeContext.GetRedeliveryCount(), consumeContext.MessageId);

            async Task RespondToCommand(object response)
            {
                await consumeContext.RespondAsync(response).ConfigureAwait(false);
            }

            if (!suppressFaults)
            {
                await handler(consumeContext.Message, delivery, RespondToCommand).ConfigureAwait(false);
                return;
            }

            try
            {
                await handler(consumeContext.Message, delivery, RespondToCommand).ConfigureAwait(false);
            }
            catch (Exception e)
            {
                // Swallowed on purpose (SuppressFaults): a rethrow would retry the handler and send a
                // Fault<TMessage> carrying the full (sensitive) message body. The message itself is never logged.
                logger.LogError(e, "Command handler on {QueueName} failed for message {MessageId}; fault suppressed",
                    queueName, consumeContext.MessageId);
            }
        };
    }

    private static MessageHandler<TMessage> CreateCommandHandler<TMessage>(ExecuteCommandHandler<TMessage> handler)
        where TMessage : class
    {
        return async consumeContext =>
        {
            async Task RespondToCommand(object response)
            {
                await consumeContext.RespondAsync(response).ConfigureAwait(false);
            }

            await handler(consumeContext.Message, RespondToCommand).ConfigureAwait(false);
        };
    }
}
