using System.Collections.Concurrent;
using System.Diagnostics;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Microsoft.Extensions.DependencyInjection;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

public interface IInteropMessage
{
    string Id { get; }
}

public record InteropBroadcast : IInteropMessage
{
    public string Id { get; init; } = null!;
}

/// <summary>Consumed from the queue named after its message type (<c>AddRoutedEventConsumer()</c>).</summary>
public record InteropRouted : IInteropMessage
{
    public string Id { get; init; } = null!;
}

/// <summary>Consumed from an explicit queue (<c>AddRoutedEventConsumer(address)</c>).</summary>
public record InteropExplicit : IInteropMessage
{
    public string Id { get; init; } = null!;
}

/// <summary>Consumed from a topic exchange with a routing key (<c>RegisterRoutedEventConsumer(exchange, key)</c>).</summary>
public record InteropTopic : IInteropMessage
{
    public string Id { get; init; } = null!;
}

/// <summary>A message a handler may fail on a given number of times (the retry gap test).</summary>
public record InteropFailing : IInteropMessage
{
    public string Id { get; init; } = null!;
}

public record InteropReceived(string Process, string Type, string Id, string? TraceId, DateTime At);

/// <summary>What the consumers of both worlds received, in arrival order.</summary>
public sealed class InteropLedger
{
    private readonly ConcurrentQueue<InteropReceived> _items = new();

    public IReadOnlyCollection<InteropReceived> Items => _items.ToArray();

    public void Add(string process, string type, string id) =>
        _items.Enqueue(new InteropReceived(process, type, id, Activity.Current?.TraceId.ToString(), DateTime.UtcNow));

    public int Count(string process, string type, string id) =>
        _items.Count(i => i.Process == process && i.Type == type && i.Id == id);
}

/// <summary>How many times a failing consumer throws, and when it was called.</summary>
public sealed class FailureScript(int failures)
{
    private readonly ConcurrentQueue<DateTime> _calls = new();

    public IReadOnlyList<DateTime> Calls => _calls.ToArray();

    public bool ShouldFail()
    {
        _calls.Enqueue(DateTime.UtcNow);
        return _calls.Count <= failures;
    }
}

public class MassTransitInteropConsumer<T>(InteropLedger ledger) : IConsumer<T>
    where T : class, IInteropMessage
{
    public Task Consume(ConsumeContext<T> context)
    {
        ledger.Add("mt", typeof(T).Name, context.Message.Id);
        return Task.CompletedTask;
    }
}

public class MassTransitFailingConsumer(InteropLedger ledger, FailureScript script) : IConsumer<InteropFailing>
{
    public Task Consume(ConsumeContext<InteropFailing> context)
    {
        if (script.ShouldFail())
        {
            throw new InvalidOperationException("scripted failure");
        }

        ledger.Add("mt", nameof(InteropFailing), context.Message.Id);
        return Task.CompletedTask;
    }
}

public class MassTransitRoutedDefinition<TMessage> : ConsumerDefinition<MassTransitInteropConsumer<TMessage>>
    where TMessage : class, IInteropMessage
{
    public MassTransitRoutedDefinition(MassTransitReplicaPrefix prefix)
    {
        EndpointName = CacheCommon.ApplyInstancePrefix(prefix.Value,
            string.Format(CacheCommon.ServiceEndpointPattern, typeof(TMessage).FullName));
    }
}

public sealed record MassTransitReplicaPrefix(string Value);

/// <summary>
///     A real MassTransit 8.5.12 bus configured as the event hub of the earlier versions was (the code of
///     <c>main</c> before the Wolverine migration: prefix entity names, 1 s / 5 s / 15 s message retry, the endpoint
///     names and flags of <c>AddBroadcastEventConsumer</c>, <c>AddRoutedEventConsumer</c> and
///     <c>RegisterRoutedEventConsumer</c>): an instance of an earlier version on the same broker.
/// </summary>
public sealed class MassTransitReplica : IAsyncDisposable
{
    private readonly ServiceProvider _provider;
    private readonly IBusControl _bus;
    private readonly string _prefix;
    private readonly List<HostReceiveEndpointHandle> _handles = [];

    private MassTransitReplica(ServiceProvider provider, string prefix)
    {
        _provider = provider;
        _bus = provider.GetRequiredService<IBusControl>();
        _prefix = prefix;
    }

    public IBus Bus => _bus;

    public static async Task<MassTransitReplica> StartAsync(RabbitMqFixture mq, string instancePrefix,
        string serviceName, InteropLedger ledger, FailureScript? failureScript = null, bool consume = true,
        bool messageRetry = true)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(ledger);
        services.AddSingleton(failureScript ?? new FailureScript(0));
        services.AddSingleton(new MassTransitReplicaPrefix(instancePrefix));
        var serviceId = Guid.NewGuid().ToString();
        var prefix = CacheCommon.GetInstancePrefix(instancePrefix);
        services.AddMassTransit(x =>
        {
            if (consume)
            {
            x.AddConsumer<MassTransitInteropConsumer<InteropBroadcast>>().Endpoint(c =>
            {
                c.Name = CacheCommon.ApplyInstancePrefix(instancePrefix,
                    string.Format(CacheCommon.ServiceEndpointPattern, serviceName + "-" + serviceId));
                c.Temporary = true;
            });
            x.AddConsumer<MassTransitInteropConsumer<InteropRouted>, MassTransitRoutedDefinition<InteropRouted>>();
            x.AddConsumer<MassTransitInteropConsumer<InteropExplicit>>().Endpoint(c =>
                c.Name = CacheCommon.ApplyInstancePrefix(instancePrefix, "interop-explicit"));
            x.AddConsumer<MassTransitFailingConsumer>().Endpoint(c =>
                c.Name = CacheCommon.ApplyInstancePrefix(instancePrefix, "interop-failing"));
            }

            x.UsingRabbitMq((context, cfg) =>
            {
                cfg.Host(mq.Host, (ushort)mq.Port, "/", h =>
                {
                    h.Username(mq.Username);
                    h.Password(mq.Password);
                });
                if (messageRetry)
                {
                    cfg.UseMessageRetry(r =>
                        r.Intervals(TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(5), TimeSpan.FromSeconds(15)));
                }

                cfg.MessageTopology.SetEntityNameFormatter(
                    new PrefixEntityNameFormatter(cfg.MessageTopology.EntityNameFormatter, prefix));
                cfg.ConfigureEndpoints(context, new DefaultEndpointNameFormatter(prefix, false));
            });
        });
        var provider = services.BuildServiceProvider();
        var replica = new MassTransitReplica(provider, instancePrefix);
        await replica._bus.StartAsync();
        return replica;
    }

    /// <summary>Like <c>IEventHubControl.RegisterRoutedEventConsumer(exchange, routingKey, handler)</c> of the earlier versions.</summary>
    /// <remarks>Returns once MassTransit reports the endpoint ready (queue declared and bound), so a message sent
    ///     right afterwards is not dropped by an exchange without a binding.</remarks>
    public async Task ConnectTopicConsumerAsync(string exchangeName, string routingKey, InteropLedger ledger)
    {
        var prefixedExchange = CacheCommon.ApplyInstancePrefix(_prefix, exchangeName);
        var queueName = $"{prefixedExchange}-{routingKey.Replace(".", "-").Replace("#", "_").Replace("*", "_")}-" +
                        Guid.NewGuid().ToString("N");
        var handle = _bus.ConnectReceiveEndpoint(queueName, e =>
        {
            e.ConfigureConsumeTopology = false;
            if (e is IRabbitMqReceiveEndpointConfigurator rabbit)
            {
                rabbit.AutoDelete = true;
                rabbit.Durable = false;
                rabbit.Bind(prefixedExchange, b =>
                {
                    b.RoutingKey = routingKey;
                    b.ExchangeType = "topic";
                });
            }

            e.Handler<InteropTopic>(context =>
            {
                ledger.Add("mt", nameof(InteropTopic), context.Message.Id);
                return Task.CompletedTask;
            });
        });
        _handles.Add(handle);
        await handle.Ready;
    }


    /// <summary>
    ///     A command responder as <c>RegisterCommandConsumer</c> of the earlier versions declared it: the classic exclusive
    ///     queue (non-durable, auto-delete) or the shared one (durable, auto-delete, bound to the durable
    ///     <c>::send</c> exchange).
    /// </summary>
    /// <remarks>Returns once MassTransit reports the endpoint ready (queue declared and bound to the shared
    ///     <c>::send</c> exchange), so a request sent right afterwards is not dropped (AB#11853).</remarks>
    public async Task RespondToCommandAsync<TRequest, TResponse>(string commandName, Func<TRequest, Task<TResponse>> handler,
        bool shared) where TRequest : class where TResponse : class
    {
        var prefixedName = CacheCommon.ApplyInstancePrefix(_prefix, commandName);
        var handle = _bus.ConnectReceiveEndpoint(prefixedName, e =>
        {
            if (e is IRabbitMqReceiveEndpointConfigurator rabbit)
            {
                rabbit.AutoDelete = true;
                rabbit.Durable = shared;
                if (shared)
                {
                    rabbit.Exclusive = false;
                    e.ConfigureConsumeTopology = false;
                    rabbit.Bind(CacheCommon.GetSharedCommandSendExchangeName(prefixedName), b =>
                    {
                        b.ExchangeType = "fanout";
                        b.Durable = true;
                        b.AutoDelete = false;
                    });
                }
            }

            e.Handler<TRequest>(async context => await context.RespondAsync(await handler(context.Message)));
        });
        _handles.Add(handle);
        await handle.Ready;
    }

    /// <summary>A request as <c>GetCommandResponseAsync</c> of the earlier versions sent it (MassTransit request client).</summary>
    public async Task<TResponse> RequestAsync<TRequest, TResponse>(string commandName, TRequest request,
        TimeSpan timeout, bool shared) where TRequest : class where TResponse : class
    {
        var prefixedName = CacheCommon.ApplyInstancePrefix(_prefix, commandName);
        var uri = shared
            ? new Uri($"exchange:{CacheCommon.GetSharedCommandSendExchangeName(prefixedName)}" +
                      "?type=fanout&durable=true&autodelete=false")
            : new Uri($"exchange:{prefixedName}?temporary=true");
        var client = _bus.CreateRequestClient<TRequest>(uri, timeout);
        var response = await client.GetResponse<TResponse>(request, default, timeout);
        return response.Message;
    }

    /// <summary>Publishes as the earlier versions did (<c>PublishAsync</c>): a send to the message type's exchange.</summary>
    public async Task PublishAsync<T>(T message) where T : class
    {
        var exchange = _bus.Topology.Message<T>().EntityNameFormatter.FormatEntityName();
        var endpoint = await _bus.GetSendEndpoint(new Uri($"exchange:{exchange}"));
        await endpoint.Send(message);
    }

    public async Task SendToQueueAsync<T>(string queueName, T message) where T : class
    {
        var endpoint = await _bus.GetSendEndpoint(
            new Uri($"queue:{CacheCommon.ApplyInstancePrefix(_prefix, queueName)}"));
        await endpoint.Send(message);
    }

    public async Task SendToExchangeAsync<T>(string exchangeName, string routingKey, T message) where T : class
    {
        var exchange = CacheCommon.ApplyInstancePrefix(_prefix, exchangeName);
        var endpoint = await _bus.GetSendEndpoint(new Uri($"exchange:{exchange}?type=topic"));
        await endpoint.Send(message, context => context.SetRoutingKey(routingKey));
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var handle in _handles)
        {
            await handle.StopAsync();
        }

        await _bus.StopAsync();
        await _provider.DisposeAsync();
    }
}
