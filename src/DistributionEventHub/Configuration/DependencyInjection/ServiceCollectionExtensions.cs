using Meshmakers.Octo.Common.DistributionEventHub;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.DependencyInjection;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.Sagas;
using Meshmakers.Octo.Common.DistributionEventHub.Sagas.Defaults;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Diagnostics.HealthChecks;
using Microsoft.Extensions.Options;

// ReSharper disable once CheckNamespace
namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
///     DI extension methods for adding distributed cache with pub sub
/// </summary>
public static class ServiceCollectionExtensions
{
    /// <summary>
    ///     Adds a distributed cache with pub sub mechanisms to the service collection
    /// </summary>
    /// <param name="services">The current service collection</param>
    /// <param name="setupAction">
    ///     An <see cref="T:System.Action`1" /> to configure the provided
    ///     <see cref="T:Meshmakers.Octo.Backend.Common.DistributionEventHub.DistributeCacheWithPubSubOptions" />.
    /// </param>
    /// <param name="configurationAction">Basic configuration of the distribution event hub.</param>
    /// <returns>
    ///     The <see cref="T:Microsoft.Extensions.DependencyInjection.IServiceCollection" /> so that additional calls
    ///     can
    ///     be chained.
    /// </returns>
    public static IDistributedEventHubBuilder AddDistributionEventHubWithOptions(this IServiceCollection services,
        Action<DistributionEventHubOptions> setupAction, Action<IDistributionEventHubConfiguration> configurationAction)
    {
        services.AddOptions();
        services.Configure(setupAction);

        AddDistributionEventHub(services, configurationAction);

        return new DistributedEventHubBuilder(services);
    }

    /// <summary>
    ///     Adds a distributed cache with pub sub mechanisms to the service collection
    /// </summary>
    /// <param name="services">The current service collection</param>
    /// <param name="configurationAction">Basic configuration of the distribution event hub.</param>
    /// <returns>
    ///     The <see cref="T:Microsoft.Extensions.DependencyInjection.IServiceCollection" /> so that additional calls
    ///     can
    ///     be chained.
    /// </returns>
    public static IDistributedEventHubBuilder AddDistributionEventHub(this IServiceCollection services,
        Action<IDistributionEventHubConfiguration> configurationAction)
    {
        services.AddOptions();

        var listenerRegistry = new WolverineListenerRegistry();
        var commandRegistry = new CommandEndpointRegistry();
        var configuration = new DistributionEventHubConfiguration(services, listenerRegistry, commandRegistry);

        // Check if the instance prefix is set in the options
        var serviceProvider = services.BuildServiceProvider();
        var options = serviceProvider.GetService<IOptions<DistributionEventHubOptions>>();

        if (!string.IsNullOrWhiteSpace(options?.Value.InstancePrefix) && options?.Value.InstancePrefix != null)
        {
            configuration.InstancePrefix = options.Value.InstancePrefix;
        }

        if (string.IsNullOrWhiteSpace(configuration.InstancePrefix))
        {
            throw DistributedOperationFailedException.NoInstancePrefix();
        }

        configurationAction.Invoke(configuration);

        // The Unique service address is set in the configuration
        if (string.IsNullOrWhiteSpace(configuration.UniqueServiceAddress))
        {
            throw DistributedOperationFailedException.NoUniqueServiceAddress();
        }

        services.ConfigureOptions<ConfigureBrokerTransportOptions>();
        
        services.TryAddSingleton<ITenantResolver, DefaultTenantResolver>();
        services.TryAddSingleton<IDistributionEventHubService, DistributionEventHubService>();
        services.AddSingleton<IBroadcastServiceAddress>(_ =>
            new BroadcastServiceAddress(configuration.UniqueServiceAddress, configuration.InstancePrefix));
        services.AddTransient<IEventHubControl, EventHubControl>();

        // Broadcast and routed events run on Wolverine in a host of their own, commands and the recurring scheduler on a
        // command host on RabbitMQ.Client (AB#11755). One runtime starts and stops them in one order (the hosted service
        // of the automatic start and IEventHubControl share it).
        services.AddSingleton(listenerRegistry);
        services.AddSingleton(commandRegistry);
        services.AddSingleton<CommandConsumerHost>();
        services.TryAddSingleton<ScheduledMessagePublisher>();
        services.AddSingleton<CommandRequestClient>();
        services.AddSingleton<ICommandRequestClient>(sp => sp.GetRequiredService<CommandRequestClient>());
        services.AddSingleton<WolverineMessagingHost>();
        services.AddSingleton<IEventMessaging>(sp => sp.GetRequiredService<WolverineMessagingHost>());
        services.AddSingleton<IEventEndpointStates>(sp => sp.GetRequiredService<WolverineMessagingHost>());
        services.AddSingleton<EventHubRuntime>();

        // The health check of the bus, under the name and with the data shape the MassTransit bus check had: Refinery
        // Studio reads it by name (AB#11755). It is unhealthy while the broker or an endpoint is down; the "ready" tag
        // only in the automatic start, so that a service that starts the hub on demand is not held back by it.
        string[] busHealthTags = configuration.AutomaticallyStartBusDuringStartup
            ? [EventHubBusHealthCheck.ReadyTag, EventHubBusHealthCheck.Tag]
            : [EventHubBusHealthCheck.Tag];
        services.AddHealthChecks().AddCheck<EventHubBusHealthCheck>(EventHubBusHealthCheck.Name,
            HealthStatus.Unhealthy, busHealthTags);
        // The two detail checks have no "ready" tag and report Degraded: a broker outage must not make a service
        // unready or restart it.
        services.AddHealthChecks().AddCheck<WolverineMessagingHealthCheck>(WolverineMessagingHealthCheck.Name,
            HealthStatus.Degraded, ["eventhub"]);
        services.AddHealthChecks().AddCheck<EndpointRecoveryHealthCheck>(EndpointRecoveryHealthCheck.Name,
            HealthStatus.Degraded, ["eventhub"]);
        if (configuration.AutomaticallyStartBusDuringStartup)
        {
            services.AddHostedService<EventHubHostedService>();
        }

        // Stops the hub with the service host, after every hosted service stopped and before the container is disposed,
        // also with the manual start: no handler runs into a disposed IServiceProvider during a shutdown.
        services.AddHostedService<EventHubShutdownService>();

        return new DistributedEventHubBuilder(services);
    }
}