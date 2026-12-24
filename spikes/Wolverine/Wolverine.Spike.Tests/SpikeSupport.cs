using System.Collections.Concurrent;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;

namespace WolverineSpike;

/// <summary>Lane broker (kind RabbitMQ on localhost, dev user) and an own instance prefix per test class.</summary>
public static class Broker
{
    public const string Host = "localhost";
    public const int Port = 5672;
    public const string User = "guest";
    public const string Password = "guest";

    public static string NewPrefix() => $"s24-wspike-{Guid.NewGuid():N}"[..20];

    public static Task<IConnection> ConnectAsync() => new ConnectionFactory
    {
        HostName = Host, Port = Port, UserName = User, Password = Password
    }.CreateConnectionAsync();
}

public sealed class Sink<T>
{
    public ConcurrentQueue<T> Items { get; } = new();
    public ConcurrentQueue<DateTime> Times { get; } = new();

    public void Add(T item)
    {
        Items.Enqueue(item);
        Times.Enqueue(DateTime.UtcNow);
    }

    public async Task<T> WaitAsync(Func<T, bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (DateTime.UtcNow < deadline)
        {
            var hit = Items.FirstOrDefault(predicate);
            if (hit is not null) return hit;
            await Task.Delay(100);
        }

        throw new TimeoutException($"No matching {typeof(T).Name} within {timeout.TotalSeconds}s");
    }
}

public static class MtNode
{
    /// <summary>Starts a real DistributionEventHub (MassTransit 8.5.12) node with the production topology.</summary>
    public static async Task<ServiceProvider> StartAsync(string prefix, string serviceAddress,
        Action<IServiceCollection> register, Action<IDistributionEventHubConfiguration> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = prefix;
            o.BrokerHost = Broker.Host;
            o.BrokerPort = Broker.Port;
            o.BrokerUser = Broker.User;
            o.BrokerPassword = Broker.Password;
        });
        register(services);
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = serviceAddress;
            config.AutomaticallyStartBusDuringStartup = false;
            configure(config);
        });
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync();
        await Task.Delay(1000);
        return provider;
    }

    public static async Task StopAsync(ServiceProvider provider)
    {
        try { await provider.GetRequiredService<IEventHubControl>().StopAsync(); } catch { /* ignore */ }
        await provider.DisposeAsync();
    }
}

/// <summary>Raw RabbitMQ.Client provisioning for Wolverine hosts that run without AutoProvision.</summary>
public static class RawTopology
{
    public static async Task ExchangeAsync(string name, string type, bool durable, bool autoDelete)
    {
        await using var connection = await Broker.ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.ExchangeDeclareAsync(name, type, durable, autoDelete);
    }

    public static async Task QueueBoundAsync(string queue, bool durable, bool autoDelete, string exchange)
    {
        await using var connection = await Broker.ConnectAsync();
        await using var channel = await connection.CreateChannelAsync();
        await channel.QueueDeclareAsync(queue, durable, exclusive: false, autoDelete);
        await channel.QueueBindAsync(queue, exchange, string.Empty);
    }
}
