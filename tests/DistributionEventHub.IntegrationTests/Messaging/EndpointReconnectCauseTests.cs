using System.Collections;
using System.Collections.Concurrent;
using System.Reflection;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Wolverine.Configuration;
using Wolverine.RabbitMQ.Internal;
using Wolverine.Runtime;
using Wolverine.Runtime.Handlers;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     AB#11876, the cause: these tests look into Wolverine 7.4.2 (reflection on private fields) and change one thing at
///     a time between the stop and the next start of an endpoint. They describe today's behaviour and are green while the
///     fault exists; the fault itself is in <see cref="EndpointReconnectTests" />.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
[Trait("Category", "EndpointReconnectCause")]
public class EndpointReconnectCauseTests(RabbitMqFixture rabbitMq)
{
    public record Ping(int Sequence);

    private const string Queue = "reconnect-cause";

    public enum Change
    {
        Nothing,
        ClearTheExecutorCache,
        RemoveTheListeningAgent,
        RestartTheHub
    }

    [Theory]
    [InlineData(Change.Nothing, "first")]
    [InlineData(Change.ClearTheExecutorCache, "second")]
    [InlineData(Change.RemoveTheListeningAgent, "second")]
    [InlineData(Change.RestartTheHub, "second")]
    public async Task TheCachedExecutorOfTheReusedAgent_DecidesWhichHandlerRuns(Change change, string expected)
    {
        await using var provider = await StartHostAsync();
        var control = provider.GetRequiredService<IEventHubControl>();
        var received = new ConcurrentQueue<string>();

        var first = Register(control, "first", received);
        await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await SendAsync(provider, 1, received);
        var runtime = Runtime(provider);
        var endpoint = QueueOf(runtime);
        var agent = runtime.Endpoints.FindListeningAgent(endpoint.Uri)!;
        var executors = Field(Field(agent, "_pipeline"), "_executors");
        var executor = Cached(executors);
        executor.Should().NotBeNull("the first message filled the cache");
        HandlerOf(executor!).Should().BeSameAs(Sticky(endpoint));
        await first.DisposeAsync();
        runtime.Endpoints.FindListeningAgent(endpoint.Uri).Should().BeSameAs(agent, "a stopped agent stays registered");

        switch (change)
        {
            case Change.ClearTheExecutorCache:
                executors.GetType().GetMethod("Remove", [typeof(Type)])!.Invoke(executors, [typeof(Ping)]);
                break;
            case Change.RemoveTheListeningAgent:
                var listeners = runtime.Endpoints.GetType().GetField("_listeners", Private)!;
                listeners.SetValue(runtime.Endpoints, listeners.FieldType.GetField("Empty")!.GetValue(null));
                break;
            case Change.RestartTheHub:
                await control.StopAsync(TestContext.Current.CancellationToken);
                await control.StartAsync(TestContext.Current.CancellationToken);
                break;
        }

        await using var second = Register(control, "second", received);
        await second.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        if (change == Change.Nothing)
        {
            runtime.Endpoints.FindListeningAgent(endpoint.Uri).Should().BeSameAs(agent, "the agent is reused");
            Cached(executors).Should().BeSameAs(executor, "the executor of the first handler is still cached");
            HandlerOf(executor!).Should().NotBeSameAs(Sticky(endpoint), "the endpoint itself knows the new handler");
        }

        await SendAsync(provider, 2, received);
        received.Should().Equal("first:1", expected + ":2");
    }

    /// <summary>The one setting that decides about parallelism: the dispatch concurrency of the listening channel.</summary>
    [Theory]
    [InlineData(null, 1)]
    [InlineData(4, 2)]
    public async Task ConsumerDispatchConcurrency_DecidesHowManyMessagesRunAtOnce(int? concurrency, int expected)
    {
        await using var provider = await StartHostAsync();
        var control = provider.GetRequiredService<IEventHubControl>();
        var endpoint = QueueOf(Runtime(provider));
        endpoint.ConsumerDispatchConcurrency = (ushort?)concurrency;

        var running = 0;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var handle = control.RegisterRoutedEventConsumer<Ping>(Queue, async _ =>
        {
            Interlocked.Increment(ref running);
            await release.Task;
        });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        try
        {
            var hub = provider.GetRequiredService<IDistributionEventHubService>();
            await await hub.SendAsync(new Uri("queue:" + Queue), new Ping(1));
            await await hub.SendAsync(new Uri("queue:" + Queue), new Ping(2));
            await Task.Delay(8000, TestContext.Current.CancellationToken);
            TestContext.Current.TestOutputHelper?.WriteLine(
                $"mode {endpoint.Mode}, prefetch {endpoint.PreFetchCount}, running {Volatile.Read(ref running)}");
            endpoint.Mode.Should().Be(EndpointMode.Inline);
            Volatile.Read(ref running).Should().Be(expected);
        }
        finally
        {
            release.TrySetResult();
        }
    }

    private const BindingFlags Private = BindingFlags.Instance | BindingFlags.NonPublic;

    private static object Field(object target, string name) =>
        target.GetType().GetField(name, Private)?.GetValue(target)
        ?? throw new InvalidOperationException($"{target.GetType()} has no value in the field {name}");

    /// <summary>The executor cached for <see cref="Ping" />, read without filling the cache.</summary>
    private static object? Cached(object executors) =>
        ((IEnumerable)executors).Cast<object>()
        .FirstOrDefault(e => e.GetType().GetProperty("Handler")?.GetValue(e) is IMessageHandler { MessageType: var type }
                             && type == typeof(Ping));

    private static object HandlerOf(object executor) => executor.GetType().GetProperty("Handler")!.GetValue(executor)!;

    private static object Sticky(Endpoint endpoint)
    {
        var arguments = new object?[] { typeof(Ping), null };
        typeof(Endpoint).GetMethod("TryFindStickyMessageHandler", Private)!.Invoke(endpoint, arguments);
        return arguments[1]!;
    }

    private static IWolverineRuntime Runtime(IServiceProvider provider)
    {
        var type = typeof(IEventHubControl).Assembly
            .GetType("Meshmakers.Octo.Common.DistributionEventHub.Messaging.WolverineMessagingHost", true)!;
        return (IWolverineRuntime)Field(provider.GetRequiredService(type), "_runtime");
    }

    private RabbitMqQueue QueueOf(IWolverineRuntime runtime) =>
        runtime.Options.Transports.GetOrCreate<RabbitMqTransport>().Queues[$"{_prefix}-{Queue}"];

    private readonly string _prefix = $"cause-{Guid.NewGuid():N}";

    private async Task<ServiceProvider> StartHostAsync()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = _prefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "EndpointReconnectCauseTestService";
            config.AutomaticallyStartBusDuringStartup = false;
        });
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        return provider;
    }

    private static EndpointHandle Register(IEventHubControl control, string name, ConcurrentQueue<string> received) =>
        control.RegisterRoutedEventConsumer<Ping>(Queue, m =>
        {
            received.Enqueue($"{name}:{m.Sequence}");
            return Task.CompletedTask;
        });

    private static async Task SendAsync(IServiceProvider provider, int sequence, ConcurrentQueue<string> received)
    {
        var hub = provider.GetRequiredService<IDistributionEventHubService>();
        await await hub.SendAsync(new Uri("queue:" + Queue), new Ping(sequence));
        await TestHelpers.WaitForCondition(
            () => received.Any(r => r.EndsWith(":" + sequence, StringComparison.Ordinal)), TimeSpan.FromSeconds(20));
    }
}
