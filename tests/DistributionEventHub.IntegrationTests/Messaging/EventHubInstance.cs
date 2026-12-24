using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

public class EventHubInteropConsumer<T>(InteropLedger ledger) : IDistributedConsumer<T>
    where T : class, IInteropMessage
{
    public Task ConsumeAsync(IDistributedContext<T> context)
    {
        ledger.Add("deh", typeof(T).Name, context.Message.Id);
        return Task.CompletedTask;
    }
}

public class EventHubFailingConsumer(InteropLedger ledger, FailureScript script) : IDistributedConsumer<InteropFailing>
{
    public Task ConsumeAsync(IDistributedContext<InteropFailing> context)
    {
        if (script.ShouldFail())
        {
            throw new InvalidOperationException("scripted failure");
        }

        ledger.Add("deh", nameof(InteropFailing), context.Message.Id);
        return Task.CompletedTask;
    }
}

/// <summary>An event hub of this version (events on Wolverine) with the same registrations as <see cref="MassTransitReplica" />.</summary>
public sealed class EventHubInstance : IAsyncDisposable
{
    private EventHubInstance(ServiceProvider provider) => Provider = provider;

    public ServiceProvider Provider { get; }

    public IDistributionEventHubService Service => Provider.GetRequiredService<IDistributionEventHubService>();

    public IEventHubControl Control => Provider.GetRequiredService<IEventHubControl>();

    public static async Task<EventHubInstance> StartAsync(RabbitMqFixture mq, string instancePrefix, string serviceName,
        InteropLedger ledger, FailureScript? failureScript = null, bool consume = true)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(ledger);
        services.AddSingleton(failureScript ?? new FailureScript(0));
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = instancePrefix;
            o.BrokerHost = mq.Host;
            o.BrokerPort = (ushort)mq.Port;
            o.BrokerUser = mq.Username;
            o.BrokerPassword = mq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = serviceName;
            config.AutomaticallyStartBusDuringStartup = false;
            if (!consume)
            {
                return;
            }

            config.AddBroadcastEventConsumer<EventHubInteropConsumer<InteropBroadcast>, InteropBroadcast>();
            config.AddRoutedEventConsumer<EventHubInteropConsumer<InteropRouted>, InteropRouted>();
            config.AddRoutedEventConsumer<EventHubInteropConsumer<InteropExplicit>, InteropExplicit>(
                "interop-explicit");
            config.AddRoutedEventConsumer<EventHubFailingConsumer, InteropFailing>("interop-failing");
        });
        var provider = services.BuildServiceProvider();
        var instance = new EventHubInstance(provider);
        await instance.Control.StartAsync();
        return instance;
    }

    public EndpointHandle ConnectTopicConsumer(string exchangeName, string routingKey, InteropLedger ledger) =>
        Control.RegisterRoutedEventConsumer<InteropTopic>(exchangeName, routingKey, message =>
        {
            ledger.Add("deh", nameof(InteropTopic), message.Id);
            return Task.CompletedTask;
        });

    public async ValueTask DisposeAsync()
    {
        await Control.StopAsync();
        await Provider.DisposeAsync();
    }
}
