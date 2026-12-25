using MassTransit;
using MassTransit.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Meshmakers.Octo.Common.DistributionEventHub.Configuration;

/// <summary>
///     Basic configuration of the distribution event hub.
/// </summary>

internal class DistributionEventHubConfiguration(IServiceCollection serviceCollection,
    WolverineListenerRegistry listenerRegistry)
    : IDistributionEventHubConfiguration
{
    private readonly ServiceCollectionBusConfigurator _busConfigurator = new(serviceCollection);
    private readonly List<string> _exclusiveCommandNames = [];
    private readonly List<Func<IServiceProvider, LegacyCommandBridge>> _legacyBridgeFactories = [];

    /// <summary>
    ///     Use the publishing message scheduler to schedule messages using the Hangfire scheduler
    /// </summary>
    public bool UsePublishMessageScheduler { get; private set; }
    
    /// <summary>
    /// Gets or sets the instance prefix for multi-instance OctoMesh deployments.
    /// </summary>
    public string InstancePrefix { get; set; } = "default";

    /// <summary>
    /// Defines the endpoint address for the scheduler
    /// </summary>
    public string SchedulerEndpointAddress { get; set; } = "queue:scheduler";

    /// <summary>
    ///     Gets or sets the unique service name.
    /// </summary>
    public string UniqueServiceAddress { get; set; } = string.Empty;

    /// <summary>
    /// Gets the endpoint name for the service.
    /// </summary>
    public string ServiceInstanceId { get; } = Guid.NewGuid().ToString();

    /// <summary>
    ///     Gets or sets a value indicating whether the bus should be automatically started during startup.
    /// </summary>
    /// <remarks>
    /// The bus can be started or stopped using the <see cref="IEventHubControl"/> service in manual mode.
    /// </remarks>
    public bool AutomaticallyStartBusDuringStartup { get; set; } = true;

    public void AddCommandClient<TRequest>(string commandName, TimeSpan? timeout = null)
        where TRequest : class
    {
        // The timeout of a call is the one the caller passes, else the default of 30 s (as with the MassTransit client).
        _ = timeout;
        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(InstancePrefix, commandName);
        serviceCollection.AddScoped<ICommandClient<TRequest>>(sp => new CommandClient<TRequest>(
            sp.GetRequiredService<ICommandRequestClient>(), sp.GetRequiredService<ILogger<CommandClient<TRequest>>>(),
            prefixedCommandName));
    }
    
    public void AddRoutedCommandClient<TRequest>()
        where TRequest : class
    {
        serviceCollection.AddScoped<IRoutedCommandClient<TRequest>, RoutedCommandClient<TRequest>>();
    }

    public void AddCommandConsumer<TConsumer, TMessage>(string commandName)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(InstancePrefix, commandName);
        AddClassicExclusiveCommandConsumer<TConsumer, TMessage>(prefixedCommandName, null);

        // Deprecation notice (AB#6909): one observer for all classic registrations, logs once at bus start.
        if (_exclusiveCommandNames.Count == 0)
        {
            serviceCollection.AddBusObserver(sp => new LegacyCommandDeprecationObserver(
                sp.GetRequiredService<ILoggerFactory>().CreateLogger(typeof(DistributionEventHubConfiguration)),
                _exclusiveCommandNames));
        }

        _exclusiveCommandNames.Add(prefixedCommandName);
    }

    public void AddCommandConsumer<TConsumer, TMessage>(string commandName, CommandConsumerOptions options)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.SuppressFaults)
        {
            throw new ArgumentException(
                "CommandConsumerOptions.SuppressFaults is not supported by AddCommandConsumer; use " +
                "IEventHubControl.RegisterCommandConsumer for endpoints that carry sensitive payloads.",
                nameof(options));
        }

        options.ValidateExclusiveByDesign(nameof(options));
        var prefixedCommandName = CacheCommon.ApplyInstancePrefix(InstancePrefix, commandName);
        if (options.IsExclusiveByDesign)
        {
            // Exclusive by design (AB#8363): classic topology, declared with a reason, so no deprecation notice.
            AddClassicExclusiveCommandConsumer<TConsumer, TMessage>(prefixedCommandName, options);
            return;
        }

        var sendExchangeName = CacheCommon.GetSharedCommandSendExchangeName(prefixedCommandName);
        var queueName = options.MigratesLegacyCommand
            ? CacheCommon.GetMigratedSharedCommandQueueName(prefixedCommandName)
            : prefixedCommandName;

        serviceCollection.AddSingleton<IConsumerDefinition<DistributedConsumer<TConsumer, TMessage>>>(
            new SharedCommandConsumerDefinition<DistributedConsumer<TConsumer, TMessage>>(queueName,
                sendExchangeName, options));
        _busConfigurator.AddConsumer<DistributedConsumer<TConsumer, TMessage>>()
            .Endpoint(c =>
            {
                c.Name = queueName;
                c.ConfigureConsumeTopology = options.ConfigureConsumeTopology;
            });
        serviceCollection.AddScoped<TConsumer>();

        if (options.MigratesLegacyCommand)
        {
            // AB#8368: MassTransit's AddBusObserver dedupes by implementation type (TryAddEnumerable), so a second
            // observer of the same type would be dropped silently. One observer owns the bridges of every migrated
            // command of this configuration; it is registered with the first one and reads the list at bus start.
            if (_legacyBridgeFactories.Count == 0)
            {
                serviceCollection.AddBusObserver(sp => new LegacyCommandBridgeObserver(
                    _legacyBridgeFactories.Select(factory => (Func<LegacyCommandBridge>)(() => factory(sp))).ToList()));
            }

            _legacyBridgeFactories.Add(sp => new LegacyCommandBridge(
                sp.GetRequiredService<IOptions<RabbitMqTransportOptions>>().Value, prefixedCommandName, queueName,
                options.LegacyProbeInterval,
                sp.GetRequiredService<ILoggerFactory>().CreateLogger<LegacyCommandBridge>()));
        }
    }
    
    /// <summary>
    ///     Classic exclusive command endpoint (<c>Temporary</c> → non-durable, auto-delete, exclusive queue). With
    ///     exclusive-by-design options only the consumer-side limits are applied; the queue stays the same.
    /// </summary>
    private void AddClassicExclusiveCommandConsumer<TConsumer, TMessage>(string prefixedCommandName,
        CommandConsumerOptions? options)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        _busConfigurator.AddConsumer<DistributedConsumer<TConsumer, TMessage>>()
            .Endpoint(c =>
            {
                c.Name = prefixedCommandName;
                c.Temporary = true;
                c.ConfigureConsumeTopology = false;
                if (options?.PrefetchCount is { } prefetchCount)
                {
                    c.PrefetchCount = prefetchCount;
                }

                if (options?.ConcurrentMessageLimit is { } concurrentMessageLimit)
                {
                    c.ConcurrentMessageLimit = concurrentMessageLimit;
                }
            });
        serviceCollection.AddScoped<TConsumer>();
    }

    public void AddBroadcastEventConsumer<TConsumer, TMessage>()
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        // The service queue of this instance: {prefix}-octo::service::{address}-{instance id}, bound to the fanout
        // exchange of the message type; not durable, exclusive to the connection (deleted with it), expires after 60 s unused (x-expires), as MassTransit declares it.
        var baseEndpointName = string.Format(CacheCommon.ServiceEndpointPattern,
            UniqueServiceAddress + "-" + ServiceInstanceId);
        var queueName = CacheCommon.ApplyInstancePrefix(InstancePrefix, baseEndpointName);
        AddEventConsumer<TConsumer, TMessage>(queueName, durable: false, autoDelete: false, exclusive: true,
            expiresAfter: TimeSpan.FromSeconds(60));
    }

    public void AddRoutedEventConsumer<TConsumer, TMessage>(string destinationAddress)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        var prefixedAddress = CacheCommon.ApplyInstancePrefix(InstancePrefix, destinationAddress);
        // bus.Send(message) without an address goes to this queue.
        EndpointConvention.Map<TMessage>(new Uri($"queue:{prefixedAddress}"));
        AddEventConsumer<TConsumer, TMessage>(prefixedAddress, durable: true, autoDelete: false, exclusive: false);
    }

    public void AddRoutedEventConsumer<TConsumer, TMessage>()
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        var baseEndpointName = string.Format(CacheCommon.ServiceEndpointPattern, typeof(TMessage).FullName);
        AddEventConsumer<TConsumer, TMessage>(CacheCommon.ApplyInstancePrefix(InstancePrefix, baseEndpointName),
            durable: true, autoDelete: false, exclusive: false);
    }

    private void AddEventConsumer<TConsumer, TMessage>(string queueName, bool durable, bool autoDelete, bool exclusive,
        TimeSpan? expiresAfter = null)
        where TConsumer : class, IDistributedConsumer<TMessage>
        where TMessage : class
    {
        var messageExchange = MessageNaming.GetMessageExchangeName(InstancePrefix, typeof(TMessage));
        listenerRegistry.Add(new ListenerSpec
        {
            QueueName = queueName,
            MessageType = typeof(TMessage),
            Durable = durable,
            AutoDelete = autoDelete,
            Exclusive = exclusive,
            ExpiresAfter = expiresAfter,
            Bindings = messageExchange == queueName ? [] : [new ExchangeBinding(messageExchange, "fanout")],
            Handler = (message, _) =>
                EventConsumerInvoker.InvokeAsync<TConsumer, TMessage>(listenerRegistry.Services, (TMessage)message)
        });
        serviceCollection.AddScoped<TConsumer>();
    }

    public ISagaRegistrationConfigurator<T>
        AddSagaStateMachine<TStateMachine, T>(Action<IRegistrationContext, ISagaConfigurator<T>>? configure = null)
        where TStateMachine : class, SagaStateMachine<T> where T : class, SagaStateMachineInstance
    {
        return _busConfigurator.AddSagaStateMachine<TStateMachine, T>();
    }

    public void AddHangfireMessageScheduler()
    {
        UsePublishMessageScheduler = true;

        _busConfigurator.AddPublishMessageScheduler();

        // AB#5867: the scheduler endpoint is instance-scoped. MassTransit's HangfireEndpointDefinition
        // ignores the endpoint name formatter, so without this every instance consumed the same
        // "hangfire" queue and a schedule could be stored by another instance's bot service, where
        // RemoveRecurringJobsByScheduleGroup never reaches it. Read lazily: InstancePrefix may still be
        // set after this call.
        _busConfigurator.AddHangfireConsumers(o => o.QueueName = HangfireSchedulerTopology.GetQueueName(InstancePrefix));
        serviceCollection.AddBusObserver(sp => new LegacyHangfireSchedulerBindingRemover(
            sp.GetRequiredService<Microsoft.Extensions.Options.IOptions<RabbitMqTransportOptions>>(),
            () => InstancePrefix,
            sp.GetRequiredService<Microsoft.Extensions.Logging.ILogger<LegacyHangfireSchedulerBindingRemover>>()));
    }

    internal void ConfigureMassTransit(Action<IBusRegistrationConfigurator> action)
    {
        action.Invoke(_busConfigurator);
    }
}