using MassTransit;
using MassTransit.RabbitMqTransport;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Services;

/// <summary>
///     Represents the event hub control
/// </summary>
internal class EventHubControl(IBusControl busControl, IBroadcastServiceAddress serviceAddress,
    ILogger<EventHubControl> logger, IOptions<RabbitMqTransportOptions> transportOptions,
    ILoggerFactory loggerFactory, EndpointRecoverySupervisor? recovery = null) : IEventHubControl
{
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        return busControl.StartAsync(cancellationToken);
    }

    public Task StopAsync(CancellationToken cancellationToken = default)
    {
        return busControl.StopAsync(cancellationToken);
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(string destinationAddress, Func<TMessage, Task> handler)
        where TMessage : class
    {
        var prefixedDestinationAddress = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, destinationAddress);

        var handle = busControl.ConnectReceiveEndpoint(prefixedDestinationAddress,
            e =>
            {
                e.Handler<TMessage>(async consumeContext =>
                {
                    await handler(consumeContext.Message).ConfigureAwait(false);
                });
            });

        return new EndpointHandle(handle, null, recovery);
    }
    
    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(string destinationAddress,
        Func<TMessage, RoutedEventDeliveryContext, Task> handler, RoutedEventConsumerOptions options)
        where TMessage : class
    {
        options.Validate();

        var prefixedDestinationAddress = CacheCommon.ApplyInstancePrefix(serviceAddress.InstancePrefix, destinationAddress);
        var coalescer = options.CoalescePendingMessages ? new PendingMessageCoalescer() : null;

        var handle = busControl.ConnectReceiveEndpoint(prefixedDestinationAddress,
            e =>
            {
                // Consumer-side settings only — no queue arguments, so an existing durable queue is reused
                // as declared (AB#5709: redeclaring it with x-max-length etc. would fail with
                // PRECONDITION_FAILED, and the producer side declares it as well).
                if (options.EffectivePrefetchCount is { } prefetchCount &&
                    e is IRabbitMqReceiveEndpointConfigurator rabbitConfigurator)
                {
                    rabbitConfigurator.PrefetchCount = prefetchCount;
                }

                if (options.EffectiveConcurrentMessageLimit is { } concurrentMessageLimit)
                {
                    e.ConcurrentMessageLimit = concurrentMessageLimit;
                }

                e.Handler<TMessage>(async consumeContext =>
                {
                    var deliveryContext = RoutedEventDeliveryContext.None;
                    if (coalescer != null)
                    {
                        var decision = await coalescer
                            .DecideAsync(() => GetPendingMessageCountAsync(consumeContext))
                            .ConfigureAwait(false);
                        if (decision == null)
                        {
                            // Superseded by a newer message already waiting in the queue: acknowledge only.
                            return;
                        }

                        deliveryContext = decision;
                    }

                    await handler(consumeContext.Message, deliveryContext).ConfigureAwait(false);
                });
            });

        return new EndpointHandle(handle, null, recovery);
    }

    /// <summary>
    ///     Ready messages waiting behind the current delivery, from a passive declare of the consumed queue on
    ///     the consuming channel. <c>null</c> when the transport is not RabbitMQ.
    /// </summary>
    private static async Task<uint?> GetPendingMessageCountAsync(ConsumeContext consumeContext)
    {
        var receiveContext = consumeContext.ReceiveContext;
        if (!receiveContext.TryGetPayload<ChannelContext>(out var channelContext) ||
            !receiveContext.TryGetPayload<ReceiveSettings>(out var receiveSettings))
        {
            return null;
        }

        var declareOk = await channelContext
            .QueueDeclarePassive(receiveSettings.QueueName, consumeContext.CancellationToken)
            .ConfigureAwait(false);
        return declareOk.MessageCount;
    }

    public EndpointHandle RegisterRoutedEventConsumer<TMessage>(Func<TMessage, Task> handler)
        where TMessage : class
    {
        var queueName = busControl.Topology.Message<TMessage>().EntityNameFormatter.FormatEntityName();
        var handle = busControl.ConnectReceiveEndpoint(queueName,
            e =>
            {
                e.Handler<TMessage>(async consumeContext =>
                {
                    await handler(consumeContext.Message).ConfigureAwait(false);
                });
            });
    
        return new EndpointHandle(handle, null, recovery);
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

        var handle = busControl.ConnectReceiveEndpoint(queueName,
            e =>
            {
                e.ConfigureConsumeTopology = false;

                if (e is IRabbitMqReceiveEndpointConfigurator rabbitConfigurator)
                {
                    rabbitConfigurator.AutoDelete = true;
                    rabbitConfigurator.Durable = false;

                    rabbitConfigurator.Bind(prefixedExchangeName, bindConfig =>
                    {
                        bindConfig.RoutingKey = routingKey;
                        bindConfig.ExchangeType = "topic";
                    });
                }

                e.Handler<TMessage>(async consumeContext =>
                {
                    await handler(consumeContext.Message).ConfigureAwait(false);
                });
            });

        return new EndpointHandle(handle, null, recovery);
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
