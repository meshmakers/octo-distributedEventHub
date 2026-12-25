using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.DependencyInjection;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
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
        services.ConfigureOptions<ConfigureMassTransitTransportOptions>();

        services.TryAddSingleton<ITenantResolver, DefaultTenantResolver>();
        services.TryAddSingleton<IDistributionEventHubService, DistributionEventHubService>();
        services.AddSingleton<IBroadcastServiceAddress>(_ =>
            new BroadcastServiceAddress(configuration.UniqueServiceAddress, configuration.InstancePrefix));
        services.AddTransient<IEventHubControl, EventHubControl>();

        // Broadcast and routed events run on Wolverine in a host of their own (AB#11755); commands and the recurring
        // scheduler stay on MassTransit. The health check has no "ready" tag and reports Degraded, like the one of
        // the MassTransit endpoints: a broker outage must not make a service unready or restart it.
        services.AddSingleton(listenerRegistry);
        services.AddSingleton(commandRegistry);
        services.AddSingleton<CommandConsumerHost>();
        services.AddSingleton<CommandRequestClient>();
        services.AddSingleton<ICommandRequestClient>(sp => sp.GetRequiredService<CommandRequestClient>());
        services.AddSingleton<WolverineMessagingHost>();
        services.AddSingleton<IEventMessaging>(sp => sp.GetRequiredService<WolverineMessagingHost>());
        services.AddHealthChecks().AddCheck<WolverineMessagingHealthCheck>(WolverineMessagingHealthCheck.Name,
            HealthStatus.Degraded, ["eventhub"]);
        if (configuration.AutomaticallyStartBusDuringStartup)
        {
            services.AddHostedService<WolverineMessagingHostedService>();
        }

        // Receive endpoints that MassTransit gave up are restarted in the process. The health check has no "ready"
        // tag and reports Degraded: a broker outage must not make a service unready or restart it.
        services.TryAddSingleton<EndpointRecoverySupervisor>();
        services.AddBusObserver(sp => sp.GetRequiredService<EndpointRecoverySupervisor>());
        services.AddHealthChecks().AddCheck<EndpointRecoveryHealthCheck>(EndpointRecoveryHealthCheck.Name,
            HealthStatus.Degraded, ["eventhub"]);


        services.AddMassTransit();
        if (!configuration.AutomaticallyStartBusDuringStartup)
        {
            services.RemoveMassTransitHostedService();
        }

        configuration.ConfigureMassTransit(x =>
        {
            if (!configuration.AutomaticallyStartBusDuringStartup)
            {
                // When the bus is started on-demand (not at startup), exclude the "ready" tag
                // from the MassTransit health check so it does not block Kubernetes readiness probes.
                x.ConfigureHealthCheckOptions(options =>
                {
                    options.Tags.Clear();
                    options.Tags.Add("masstransit");
                });
            }

            var prefixedSchedulerAddress = CacheCommon.ApplyInstancePrefixToUri(configuration.InstancePrefix,
                new Uri(configuration.SchedulerEndpointAddress));
            x.AddMessageScheduler(prefixedSchedulerAddress);

            x.UsingRabbitMq((context, cfg) =>
            {
                try
                {
                    if (configuration.UsePublishMessageScheduler)
                    {
                        cfg.UsePublishMessageScheduler();
                    }

                    cfg.UseMessageScheduler(prefixedSchedulerAddress);

                    // Bounded in-process retry for every consumer so a transient failure (e.g. the
                    // identity CK not yet imported at cold start, or a brief MongoDB blip) is retried
                    // instead of faulting the message on the first error. OctoMesh consumers are
                    // idempotent by design, so re-processing is safe. Longer outages are covered by the
                    // durable tenant-lifecycle reconciler rather than by holding the message here
                    // (AB#4348 Phase 5).
                    cfg.UseMessageRetry(r =>
                        r.Intervals(
                            TimeSpan.FromSeconds(1),
                            TimeSpan.FromSeconds(5),
                            TimeSpan.FromSeconds(15)));

                    cfg.MessageTopology.SetEntityNameFormatter(
                        new PrefixEntityNameFormatter(cfg.MessageTopology.EntityNameFormatter,
                            CacheCommon.GetInstancePrefix(configuration.InstancePrefix)));

                    cfg.ConfigureEndpoints(context,
                        new DefaultEndpointNameFormatter(CacheCommon.GetInstancePrefix(configuration.InstancePrefix),
                            false));
                }
                catch (Exception e)
                {
                    Console.WriteLine(e);
                    throw;
                }
            });
        });

        return new DistributedEventHubBuilder(services);
    }
}