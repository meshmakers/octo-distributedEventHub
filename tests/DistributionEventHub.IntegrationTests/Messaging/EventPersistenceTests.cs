using System.Collections.Concurrent;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Scheduling;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Events, commands and schedules are persistent (<c>delivery_mode</c> 2), whichever way they take: a durable queue
///     alone keeps nothing over a restart of the broker. The messages are read from the queue as they lie in the broker.
///     Answers and faults of commands are transient on purpose and not covered here.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public sealed class EventPersistenceTests(RabbitMqFixture rabbitMq) : IAsyncLifetime
{
    private readonly string _prefix = $"persist-{Guid.NewGuid():N}";
    private IConnection _connection = null!;
    private IChannel _channel = null!;

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task Send_ToAQueue_IsPersistent()
    {
        await using var hub = await StartHubAsync();

        await await Service(hub).SendAsync(new Uri("queue:sent"), new PersistentEvent { Number = 1 }, Token);

        await AssertPersistentAsync($"{_prefix}-sent");
    }

    [Fact]
    public async Task Publish_IsPersistent()
    {
        await using var hub = await StartHubAsync();
        var queue = await BindQueueAsync(MessageNaming.GetMessageExchangeName(_prefix, typeof(PersistentEvent)));

        await Service(hub).PublishAsync(new PersistentEvent { Number = 1 }, Token);

        await AssertPersistentAsync(queue);
    }

    [Fact]
    public async Task SendToExchange_WithATopic_IsPersistent()
    {
        await using var hub = await StartHubAsync();
        var queue = await BindQueueAsync($"{_prefix}-topic", ExchangeType.Topic, "a.#");

        await Service(hub).SendToExchangeAsync("topic", "a.b", new PersistentEvent { Number = 1 }, Token);

        await AssertPersistentAsync(queue);
    }

    /// <summary>
    ///     A message handed back is no redelivery of the broker: Wolverine publishes a copy and acknowledges the original.
    ///     The original is persistent here, published by hand, so only the copy can be transient. The hub always connects as
    ///     the core user: the restricted adapter user may not publish the copy to the default exchange, so there is none.
    /// </summary>
    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HandedBackToTheQueue_StaysPersistent(bool severalMessageTypes)
    {
        var ledger = new ShutdownLedger { Fail = () => new ObjectDisposedException("IServiceProvider") };
        await using var hub = await StartHubAsync(ledger, config =>
        {
            config.AddRoutedEventConsumer<ShutdownRoutedConsumer, ShutdownRouted>("handed-back");
            if (severalMessageTypes)
            {
                config.AddRoutedEventConsumer<ShutdownBroadcastConsumer, ShutdownBroadcast>("handed-back");
            }
        }, asCoreUser: true);
        hub.GetRequiredService<WolverineMessagingHost>().MarkStopping();
        var body = MassTransitEnvelopeCodec.WriteMessage(new ShutdownRouted { Id = "kept" },
            [MassTransitEnvelopeCodec.Urn(typeof(ShutdownRouted))], Guid.NewGuid().ToString());
        // As the codec completes a stored envelope: Wolverine cannot read "headers": null.
        body = System.Text.Encoding.UTF8.GetBytes(MassTransitEnvelopeCodec.Complete(
            System.Text.Json.Nodes.JsonNode.Parse(body)!.AsObject(), "rabbitmq://localhost/test").ToJsonString());

        await _channel.BasicPublishAsync($"{_prefix}-handed-back", "", true,
            MassTransitEnvelopeCodec.Properties(true, null, Guid.NewGuid().ToString()), body, Token);
        await TestHelpers.WaitForCondition(() => Volatile.Read(ref ledger.Calls) >= 3, TimeSpan.FromSeconds(30));
        await hub.GetRequiredService<IEventHubControl>().StopAsync(Token);

        await AssertPersistentAsync($"{_prefix}-handed-back");
    }

    [Fact]
    public async Task MovedToTheErrorQueue_IsPersistent()
    {
        var ledger = new ShutdownLedger { Fail = () => new InvalidOperationException("scripted failure") };
        await using var hub = await StartHubAsync(ledger,
            config => config.AddRoutedEventConsumer<ShutdownRoutedConsumer, ShutdownRouted>("failing"));

        await await Service(hub).SendAsync(new Uri("queue:failing"), new ShutdownRouted { Id = "broken" }, Token);

        // One call and three retries (1 s, 5 s, 15 s), then the error queue.
        await TestHelpers.WaitForCondition(() => Volatile.Read(ref ledger.Calls) >= 4, TimeSpan.FromSeconds(60));
        await TestHelpers.WaitForConditionAsync(
            async () => await rabbitMq.CountMessagesAsync($"{_prefix}-failing_error") == 1, TimeSpan.FromSeconds(20));
        await AssertPersistentAsync($"{_prefix}-failing_error");
    }

    [Fact]
    public async Task Command_IsPersistent()
    {
        await using var hub = await StartHubAsync();
        await using var endpoint = hub.GetRequiredService<IEventHubControl>()
            .RegisterCommandConsumer<PersistentQuestion>("command",
                (question, respond) => respond(new PersistentAnswer { Number = question.Number }),
                new CommandConsumerOptions());
        await endpoint.WaitUntilReadyAsync(Token);
        var queue = await BindQueueAsync(CacheCommon.GetSharedCommandSendExchangeName($"{_prefix}-command"));

        await Service(hub).GetCommandResponseAsync<PersistentQuestion, PersistentAnswer>("command",
            new PersistentQuestion { Number = 1 }, new CommandSendOptions(), Token);

        await AssertPersistentAsync(queue);
    }

    [Fact]
    public async Task ScheduleCreationAndTick_ArePersistent()
    {
        await using var hub = await StartHubAsync();
        var queue = await BindQueueAsync(SchedulingNames.ScheduleRecurringExchange(_prefix));

        await Service(hub).ScheduleRecurringSendAsync(new PersistentEvent { Number = 1 }, "queue:tick",
            new RecurringSchedulingOptions("0 0 1 1 *", "id", "group", "text"));
        await AssertPersistentAsync(queue);

        // The tick as the Hangfire job sends it.
        await hub.GetRequiredService<ScheduledMessagePublisher>().SendScheduledAsync(new HangfireScheduledMessageData
        {
            DestinationAddress = $"queue:{_prefix}-tick", Body = "{\"message\":{}}"
        }, Token);
        await AssertPersistentAsync($"{_prefix}-tick");
    }

    private static IDistributionEventHubService Service(ServiceProvider hub) =>
        hub.GetRequiredService<IDistributionEventHubService>();

    private Task<ServiceProvider> StartHubAsync(ShutdownLedger? ledger = null,
        Action<IDistributionEventHubConfiguration>? register = null, bool asCoreUser = false) =>
        PersistenceHub.StartAsync(rabbitMq.Host, rabbitMq.Port, asCoreUser ? rabbitMq.CoreUsername : rabbitMq.Username,
            asCoreUser ? rabbitMq.CorePassword : rabbitMq.Password, _prefix, ledger, register);

    /// <summary>A durable queue on an exchange of the hub, declared as the hub declares it.</summary>
    private Task<string> BindQueueAsync(string exchange, string type = ExchangeType.Fanout, string routingKey = "") =>
        PersistenceHub.BindQueueAsync(_channel, exchange, type, routingKey);

    private async Task AssertPersistentAsync(string queue)
    {
        BasicGetResult? message = null;
        await TestHelpers.WaitForConditionAsync(
            async () => (message = await _channel.BasicGetAsync(queue, true, Token)) != null, TimeSpan.FromSeconds(20));
        message!.BasicProperties.DeliveryMode.Should().Be(DeliveryModes.Persistent,
            "a transient message in {0} is lost when the broker restarts", queue);
    }

    public async ValueTask InitializeAsync()
    {
        _connection = await new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.CoreUsername,
            Password = rabbitMq.CorePassword
        }.CreateConnectionAsync(Token);
        _channel = await _connection.CreateChannelAsync(cancellationToken: Token);
    }

    public async ValueTask DisposeAsync()
    {
        await _channel.DisposeAsync();
        await _connection.DisposeAsync();
    }
}

/// <summary>
///     The broker restarts while events wait for a consumer that is not there: none is lost and all are handled
///     afterwards. The test stops a broker of its own (<see cref="ThrowawayRabbitMq" />), never the shared one.
/// </summary>
[Trait("Category", "Integration")]
public sealed class EventBrokerRestartTests
{
    private const int Count = 10;
    private const string Prefix = "restart";

    private static CancellationToken Token => TestContext.Current.CancellationToken;

    [Fact]
    public async Task BrokerRestartsWhileEventsWait_NoneIsLost_AllAreHandledAfterwards()
    {
        await using var broker = await ThrowawayRabbitMq.StartAsync();
        string published;
        string topic;
        await using (var connection = await ConnectAsync(broker))
        await using (var channel = await connection.CreateChannelAsync(new CreateChannelOptions(true, true), Token))
        {
            published = await PersistenceHub.BindQueueAsync(channel,
                MessageNaming.GetMessageExchangeName(Prefix, typeof(PersistentEvent)), ExchangeType.Fanout, "");
            topic = await PersistenceHub.BindQueueAsync(channel, $"{Prefix}-topic", ExchangeType.Topic, "a.#");

            // The control: a transient message in a durable queue does not survive, so the restart is a real one.
            await channel.QueueDeclareAsync("control", true, false, false, cancellationToken: Token);
            await channel.BasicPublishAsync("", "control", true,
                new BasicProperties { DeliveryMode = DeliveryModes.Transient }, new byte[] { 1 }, Token);
        }

        await using (var hub = await StartHubAsync(broker))
        {
            var service = hub.GetRequiredService<IDistributionEventHubService>();
            for (var i = 1; i <= Count; i++)
            {
                await await service.SendAsync(new Uri("queue:waiting"), new PersistentEvent { Number = i }, Token);
                await service.PublishAsync(new PersistentEvent { Number = i }, Token);
                await service.SendToExchangeAsync("topic", "a.b", new PersistentEvent { Number = i }, Token);
            }

            await hub.GetRequiredService<IEventHubControl>().StopAsync(Token);
        }

        (await CountAsync(broker, $"{Prefix}-waiting", published, topic, "control"))
            .Should().Equal([Count, Count, Count, 1], "every event waits before the restart");

        await broker.StopBrokerAsync();
        await broker.StartBrokerAsync();

        (await CountAsync(broker, $"{Prefix}-waiting", published, topic, "control"))
            .Should().Equal([Count, Count, Count, 0], "sent, published and topic events survive, the transient control does not");

        var received = new ConcurrentQueue<int>();
        await using var next = await StartHubAsync(broker);
        await using (var consumer = next.GetRequiredService<IEventHubControl>().RegisterRoutedEventConsumer<PersistentEvent>(
                         "waiting", message =>
                         {
                             received.Enqueue(message.Number);
                             return Task.CompletedTask;
                         }))
        {
            await consumer.WaitUntilReadyAsync(Token);
            await TestHelpers.WaitForCondition(() => received.Count >= Count, TimeSpan.FromSeconds(30));
        }

        received.Should().BeEquivalentTo(Enumerable.Range(1, Count), "every event is handled once after the restart");
        await next.GetRequiredService<IEventHubControl>().StopAsync(Token);
    }

    private static Task<ServiceProvider> StartHubAsync(ThrowawayRabbitMq broker) =>
        PersistenceHub.StartAsync(broker.Host, broker.Port, "guest", "guest", Prefix);

    private static Task<IConnection> ConnectAsync(ThrowawayRabbitMq broker) =>
        new ConnectionFactory { HostName = broker.Host, Port = broker.Port, UserName = "guest", Password = "guest" }
            .CreateConnectionAsync(Token);

    private static async Task<uint[]> CountAsync(ThrowawayRabbitMq broker, params string[] queues)
    {
        await using var connection = await ConnectAsync(broker);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: Token);
        var counts = new List<uint>();
        foreach (var queue in queues)
        {
            counts.Add((await channel.QueueDeclarePassiveAsync(queue, Token)).MessageCount);
        }

        return counts.ToArray();
    }
}

/// <summary>What both test classes need: a hub with the manual start and a durable queue on one of its exchanges.</summary>
internal static class PersistenceHub
{
    public static async Task<ServiceProvider> StartAsync(string host, int port, string user, string password,
        string prefix, ShutdownLedger? ledger = null, Action<IDistributionEventHubConfiguration>? register = null)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(ledger ?? new ShutdownLedger());
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = prefix;
            o.BrokerHost = host;
            o.BrokerPort = (ushort)port;
            o.BrokerUser = user;
            o.BrokerPassword = password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "Persistence";
            config.AutomaticallyStartBusDuringStartup = false;
            register?.Invoke(config);
        });
        var provider = services.BuildServiceProvider();
        await provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        return provider;
    }

    public static async Task<string> BindQueueAsync(IChannel channel, string exchange, string type, string routingKey)
    {
        var token = TestContext.Current.CancellationToken;
        var queue = exchange + "-persistence-tap";
        await channel.ExchangeDeclareAsync(exchange, type, true, false, cancellationToken: token);
        await channel.QueueDeclareAsync(queue, true, false, false, cancellationToken: token);
        await channel.QueueBindAsync(queue, exchange, routingKey, cancellationToken: token);
        return queue;
    }
}

public sealed record PersistentEvent
{
    public int Number { get; init; }
}

public sealed record PersistentQuestion
{
    public int Number { get; init; }
}

public sealed record PersistentAnswer
{
    public int Number { get; init; }
}
