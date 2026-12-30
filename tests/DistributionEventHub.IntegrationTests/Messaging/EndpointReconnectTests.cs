using System.Collections.Concurrent;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     AB#11876: a receive endpoint is stopped and connected again on the same queue in a running process, as the
///     redeploy of a pipeline does. Only the handler and the options registered last may be in effect. The tests use
///     nothing but the public interfaces of the hub, so they compile and run on the MassTransit hub (2505f19) as well.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
[Trait("Category", "EndpointReconnect")]
public class EndpointReconnectTests(RabbitMqFixture rabbitMq)
{
    public record Ping(int Sequence);

    public record Pong(int Sequence);

    public record AskRequest(int Value);

    public record AskResponse(string Handler);

    /// <summary>The ways a routed event consumer is registered at runtime on a queue whose name stays the same.</summary>
    public enum Registration
    {
        ExplicitQueue,
        ExplicitQueueDefaultOptions,
        ExplicitQueueLatestOnly,
        MessageTypeQueue
    }

    [Theory]
    [InlineData(Registration.ExplicitQueue, true, 0)]
    [InlineData(Registration.ExplicitQueue, true, 5000)]
    [InlineData(Registration.ExplicitQueue, false, 0)]
    [InlineData(Registration.ExplicitQueueDefaultOptions, true, 0)]
    [InlineData(Registration.ExplicitQueueLatestOnly, true, 0)]
    [InlineData(Registration.MessageTypeQueue, true, 0)]
    public async Task AfterReconnect_OnlyTheNewHandlerReceives(Registration registration, bool firstHandledAMessage,
        int pauseMilliseconds)
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();

        var first = await RegisterAsync(host, registration, "first", received);
        if (firstHandledAMessage)
        {
            await SendAndWaitAsync(host, registration, 1, received);
        }

        await first.DisposeAsync();
        await Task.Delay(pauseMilliseconds, TestContext.Current.CancellationToken);

        await using var second = await RegisterAsync(host, registration, "second", received);
        for (var i = 2; i <= 4; i++)
        {
            await SendAndWaitAsync(host, registration, i, received);
        }

        received.Where(r => !r.EndsWith(":1", StringComparison.Ordinal))
            .Should().Equal("second:2", "second:3", "second:4");
    }

    [Fact]
    public async Task AfterSeveralReconnects_OnlyTheLastHandlerReceives()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        for (var i = 1; i <= 4; i++)
        {
            await using var handle = await RegisterAsync(host, Registration.ExplicitQueue, "h" + i, received);
            await SendAndWaitAsync(host, Registration.ExplicitQueue, i, received);
        }

        received.Should().Equal("h1:1", "h2:2", "h3:3", "h4:4");
    }

    [Fact]
    public async Task ReconnectWithAnotherMessageType_ThenWithTheFirstOne_TheNewHandlersReceive()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();

        await using (await RegisterAsync(host, Registration.ExplicitQueue, "ping-1", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        var pong = host.Control.RegisterRoutedEventConsumer<Pong>(Queue, m => Add(received, "pong-1", m.Sequence));
        await pong.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        await await host.Hub.SendAsync(new Uri("queue:" + Queue), new Pong(2));
        await WaitForCountAsync(received, 2);
        await pong.DisposeAsync();

        await using (await RegisterAsync(host, Registration.ExplicitQueue, "ping-2", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 3, received);
        }

        received.Should().Equal("ping-1:1", "pong-1:2", "ping-2:3");
    }

    [Fact]
    public async Task AfterStop_NoHandlerReceives_AndTheWaitingMessageGoesToTheNextHandler()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueue, "first", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        await SendAsync(host, Registration.ExplicitQueue, 2);
        await Task.Delay(3000, TestContext.Current.CancellationToken);
        received.Should().Equal(["first:1"], "a stopped endpoint receives nothing");

        await using var second = await RegisterAsync(host, Registration.ExplicitQueue, "second", received);
        await WaitForCountAsync(received, 2);
        received.Should().Equal("first:1", "second:2");
    }

    /// <summary>The options of a redeployed trigger change: the coalescing of the old registration must be gone.</summary>
    [Fact]
    public async Task ReconnectFromLatestOnlyToDefault_HandlesTheWholeBacklog()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        await using (await RegisterAsync(host, Registration.ExplicitQueueLatestOnly, "latest", received))
        {
            await SendAndWaitAsync(host, Registration.ExplicitQueue, 1, received);
        }

        for (var i = 2; i <= 6; i++)
        {
            await SendAsync(host, Registration.ExplicitQueue, i);
        }

        await using var second = await RegisterAsync(host, Registration.ExplicitQueueDefaultOptions, "default", received);
        await Task.Delay(5000, TestContext.Current.CancellationToken);
        received.Skip(1).Should().BeEquivalentTo("default:2", "default:3", "default:4", "default:5", "default:6");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CommandConsumer_AfterReconnect_TheNewHandlerAnswers(bool shared)
    {
        await using var host = await StartHostAsync();
        var command = "reconnect-command-" + shared;
        for (var i = 1; i <= 3; i++)
        {
            var name = "h" + i;
            ExecuteCommandHandler<AskRequest> handler = (_, respond) => respond(new AskResponse(name));
            await using var handle = shared
                ? host.Control.RegisterCommandConsumer(command, handler, new CommandConsumerOptions())
                : host.Control.RegisterCommandConsumer(command, handler);
            await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            var answer = shared
                ? await host.Hub.GetCommandResponseAsync<AskRequest, AskResponse>(command, new AskRequest(i),
                    new CommandSendOptions(), TestContext.Current.CancellationToken)
                : await host.Hub.GetCommandResponseAsync<AskRequest, AskResponse>(command, new AskRequest(i),
                    TestContext.Current.CancellationToken, TimeSpan.FromSeconds(20));
            answer.Handler.Should().Be(name);
        }
    }

    [Fact]
    public async Task TopicConsumer_GetsAQueueOfItsOwnWithEveryRegistration_AndTheNewHandlerReceives()
    {
        await using var host = await StartHostAsync();
        var received = new ConcurrentQueue<string>();
        for (var i = 1; i <= 2; i++)
        {
            var name = "h" + i;
            await using var handle = host.Control.RegisterRoutedEventConsumer<Ping>("reconnect-topic", "a.b",
                m => Add(received, name, m.Sequence));
            await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
            await host.Hub.SendToExchangeAsync("reconnect-topic", "a.b", new Ping(i));
            await WaitForCountAsync(received, i);
        }

        received.Should().Equal("h1:1", "h2:2");
    }

    /// <summary>
    ///     Two messages of one queue with a handler that holds the first one. The output says where the second one is:
    ///     ready in the queue or already delivered to the process (prefetched).
    /// </summary>
    [Theory]
    [InlineData("no options", null, null, true)]
    [InlineData("default options", null, null, false)]
    [InlineData("prefetch 8, limit 4", 8, 4, false)]
    public async Task TwoMessagesOfOneQueue_RunInParallel(string name, int? prefetch, int? limit, bool withoutOptions)
    {
        await using var host = await StartHostAsync();
        var running = 0;
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        async Task Hold()
        {
            Interlocked.Increment(ref running);
            await release.Task;
        }

        await using var handle = withoutOptions
            ? host.Control.RegisterRoutedEventConsumer<Ping>(Queue, _ => Hold())
            : host.Control.RegisterRoutedEventConsumer<Ping>(Queue, (_, _) => Hold(),
                new RoutedEventConsumerOptions { PrefetchCount = prefetch, ConcurrentMessageLimit = limit });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        try
        {
            await SendAsync(host, Registration.ExplicitQueue, 1);
            await SendAsync(host, Registration.ExplicitQueue, 2);
            await Task.Delay(8000, TestContext.Current.CancellationToken);
            var ready = await CountReadyAsync(host.Prefix + "-" + Queue);
            Volatile.Read(ref running).Should().Be(2,
                "both messages run at once ({0}); ready in the queue: {1}", name, ready?.ToString() ?? "queue not found");
        }
        finally
        {
            release.TrySetResult();
        }
    }

    private const string Queue = "endpoint-reconnect";

    private static Task Add(ConcurrentQueue<string> received, string handler, int sequence)
    {
        received.Enqueue($"{handler}:{sequence}");
        return Task.CompletedTask;
    }

    private static async Task<EndpointHandle> RegisterAsync(TestHost host, Registration registration, string name,
        ConcurrentQueue<string> received)
    {
        var handle = registration switch
        {
            Registration.ExplicitQueue => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                m => Add(received, name, m.Sequence)),
            Registration.ExplicitQueueDefaultOptions => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                (m, _) => Add(received, name, m.Sequence), RoutedEventConsumerOptions.Default),
            Registration.ExplicitQueueLatestOnly => host.Control.RegisterRoutedEventConsumer<Ping>(Queue,
                (m, _) => Add(received, name, m.Sequence), RoutedEventConsumerOptions.LatestOnly),
            _ => host.Control.RegisterRoutedEventConsumer<Ping>(m => Add(received, name, m.Sequence))
        };
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        return handle;
    }

    private static async Task SendAsync(TestHost host, Registration registration, int sequence)
    {
        if (registration == Registration.MessageTypeQueue)
        {
            await host.Hub.PublishAsync(new Ping(sequence));
        }
        else
        {
            await await host.Hub.SendAsync(new Uri("queue:" + Queue), new Ping(sequence));
        }
    }

    private static async Task SendAndWaitAsync(TestHost host, Registration registration, int sequence,
        ConcurrentQueue<string> received)
    {
        await SendAsync(host, registration, sequence);
        await TestHelpers.WaitForCondition(
            () => received.Any(r => r.EndsWith(":" + sequence, StringComparison.Ordinal)), TimeSpan.FromSeconds(20));
    }

    private static Task WaitForCountAsync(ConcurrentQueue<string> received, int count) =>
        TestHelpers.WaitForCondition(() => received.Count >= count, TimeSpan.FromSeconds(20));

    private async Task<uint?> CountReadyAsync(string queue)
    {
        var factory = new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.CoreUsername, Password = rabbitMq.CorePassword
        };
        await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        try
        {
            return (await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken)).MessageCount;
        }
        catch (RabbitMQ.Client.Exceptions.OperationInterruptedException)
        {
            return null;
        }
    }

    private async Task<TestHost> StartHostAsync()
    {
        var prefix = $"reconnect-{Guid.NewGuid():N}";
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = prefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "EndpointReconnectTestService";
            config.AutomaticallyStartBusDuringStartup = false;
        });

        var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(TestContext.Current.CancellationToken);
        return new TestHost(provider, control, provider.GetRequiredService<IDistributionEventHubService>(), prefix);
    }

    private sealed record TestHost(ServiceProvider Provider, IEventHubControl Control, IDistributionEventHubService Hub,
        string Prefix) : IAsyncDisposable
    {
        public async ValueTask DisposeAsync()
        {
            await Control.StopAsync();
            await Provider.DisposeAsync();
        }
    }
}
