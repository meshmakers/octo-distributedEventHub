using FluentAssertions;
using MassTransit;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Messaging;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     Commands between the two worlds on one broker (AB#11755, M2): a real MassTransit 8.5.12 requester against the
///     command host of this version, and the request client of this version against a real MassTransit responder, on the
///     classic exclusive and on the shared topology, each with the answer, the fault and the timeout.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class CommandInteropTests(RabbitMqFixture rabbitMq) : IAsyncLifetime
{
    private readonly List<ServiceProvider> _providers = [];
    private readonly List<MassTransitReplica> _replicas = [];
    private readonly string _prefix = $"cmdint-{Guid.NewGuid():N}";

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        foreach (var replica in _replicas)
        {
            await replica.DisposeAsync();
        }

        foreach (var provider in _providers)
        {
            try
            {
                await provider.GetRequiredService<IEventHubControl>().StopAsync();
            }
            catch
            {
                // ignore
            }

            await provider.DisposeAsync();
        }
    }

    private static string NewCommandName() => $"octo::method::test::type::m-{Guid.NewGuid():N}";

    private async Task<ServiceProvider> StartHubAsync(string serviceName)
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
            config.UniqueServiceAddress = serviceName;
            config.AutomaticallyStartBusDuringStartup = false;
        });
        var provider = services.BuildServiceProvider();
        _providers.Add(provider);
        await provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        return provider;
    }

    private async Task<MassTransitReplica> StartReplicaAsync(string serviceName, bool messageRetry)
    {
        var replica = await MassTransitReplica.StartAsync(rabbitMq, _prefix, serviceName, new InteropLedger(),
            consume: false, messageRetry: messageRetry);
        _replicas.Add(replica);
        return replica;
    }

    private static CommandConsumerOptions SharedOptions() => new();

    private static EndpointHandle RegisterHubResponder(ServiceProvider hub, string commandName, bool shared,
        ExecuteCommandHandler<MethodTestRequest> handler) =>
        shared
            ? hub.GetRequiredService<IEventHubControl>()
                .RegisterCommandConsumer(commandName, handler, SharedOptions())
            : hub.GetRequiredService<IEventHubControl>().RegisterCommandConsumer(commandName, handler);

    private static Task<MethodTestResponse> HubRequestAsync(ServiceProvider hub, string commandName, bool shared,
        TimeSpan timeout) =>
        shared
            ? hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, MethodTestResponse>(commandName,
                    new MethodTestRequest { Value = "ping" },
                    new CommandSendOptions { Timeout = timeout }, TestContext.Current.CancellationToken)
            : hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, MethodTestResponse>(commandName,
                    new MethodTestRequest { Value = "ping" }, TestContext.Current.CancellationToken, timeout);

    private static Task<InteropEnvelope<InteropPayload>> HubGenericRequestAsync(ServiceProvider hub,
        string commandName, bool shared, TimeSpan timeout) =>
        shared
            ? hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, InteropEnvelope<InteropPayload>>(commandName,
                    new MethodTestRequest { Value = "ping" },
                    new CommandSendOptions { Timeout = timeout }, TestContext.Current.CancellationToken)
            : hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, InteropEnvelope<InteropPayload>>(commandName,
                    new MethodTestRequest { Value = "ping" }, TestContext.Current.CancellationToken, timeout);

    // ---- MassTransit requester -> command host of this version ----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MassTransitRequester_GetsTheAnswerOfTheCommandHost(bool shared)
    {
        var commandName = NewCommandName();
        var hub = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(hub, commandName, shared, async (message, respond) =>
            await respond(new MethodTestResponse { Value = message.Value + "-pong", Instance = "hub" }));
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var mt = await StartReplicaAsync("Requester", true);

        var response = await mt.RequestAsync<MethodTestRequest, MethodTestResponse>(commandName,
            new MethodTestRequest { Value = "ping" }, TimeSpan.FromSeconds(20), shared);

        response.Value.Should().Be("ping-pong");
        response.Instance.Should().Be("hub");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MassTransitRequester_GetsTheFaultOfTheCommandHost(bool shared)
    {
        var commandName = NewCommandName();
        var hub = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(hub, commandName, shared,
            (_, _) => throw new InvalidOperationException("scripted command failure"));
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var mt = await StartReplicaAsync("Requester", true);

        // the command host retries 1 s, 5 s and 15 s as the hub always did, then answers with the fault
        var act = () => mt.RequestAsync<MethodTestRequest, MethodTestResponse>(commandName,
            new MethodTestRequest { Value = "ping" }, TimeSpan.FromSeconds(60), shared);

        var fault = await act.Should().ThrowAsync<RequestFaultException>();
        fault.Which.Message.Should().Contain("scripted command failure");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MassTransitRequester_TimesOutWhenTheCommandHostDoesNotAnswer(bool shared)
    {
        var commandName = NewCommandName();
        var hub = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(hub, commandName, shared, async (_, _) =>
            await Task.Delay(TimeSpan.FromSeconds(6)));
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var mt = await StartReplicaAsync("Requester", true);

        var act = () => mt.RequestAsync<MethodTestRequest, MethodTestResponse>(commandName,
            new MethodTestRequest { Value = "ping" }, TimeSpan.FromSeconds(2), shared);

        await act.Should().ThrowAsync<RequestTimeoutException>();
    }

    // ---- request client of this version -> MassTransit responder ----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubRequester_GetsTheAnswerOfAMassTransitResponder(bool shared)
    {
        var commandName = NewCommandName();
        var mt = await StartReplicaAsync("Responder", false);
        await mt.RespondToCommandAsync<MethodTestRequest, MethodTestResponse>(commandName,
            message => Task.FromResult(new MethodTestResponse { Value = message.Value + "-pong", Instance = "mt" }),
            shared);
        var hub = await StartHubAsync("Requester");

        var response = await HubRequestAsync(hub, commandName, shared, TimeSpan.FromSeconds(20));

        response.Value.Should().Be("ping-pong");
        response.Instance.Should().Be("mt");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubRequester_GetsTheFaultOfAMassTransitResponder(bool shared)
    {
        var commandName = NewCommandName();
        var mt = await StartReplicaAsync("Responder", false);
        await mt.RespondToCommandAsync<MethodTestRequest, MethodTestResponse>(commandName,
            _ => throw new InvalidOperationException("scripted command failure"), shared);
        var hub = await StartHubAsync("Requester");

        var act = () => HubRequestAsync(hub, commandName, shared, TimeSpan.FromSeconds(20));

        var failed = await act.Should().ThrowAsync<DistributedOperationFailedException>();
        failed.Which.ToString().Should().Contain("scripted command failure");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubRequester_TimesOutWhenAMassTransitResponderDoesNotAnswer(bool shared)
    {
        var commandName = NewCommandName();
        var mt = await StartReplicaAsync("Responder", false);
        await mt.RespondToCommandAsync<MethodTestRequest, MethodTestResponse>(commandName, async _ =>
        {
            await Task.Delay(TimeSpan.FromSeconds(6));
            return new MethodTestResponse { Value = "late", Instance = "mt" };
        }, shared);
        var hub = await StartHubAsync("Requester");

        var act = () => HubRequestAsync(hub, commandName, shared, TimeSpan.FromSeconds(2));

        await act.Should().ThrowAsync<DistributionTimeoutException>();
    }

    // ---- the consumer of a command restarts: the next request is answered (no 404 on the send exchange) ----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubRequester_IsAnswered_AfterTheCommandConsumerRestarted(bool shared)
    {
        var commandName = NewCommandName();
        var responder = await StartHubAsync("Responder");
        var requester = await StartHubAsync("Requester");
        ExecuteCommandHandler<MethodTestRequest> handler = async (message, respond) =>
            await respond(new MethodTestResponse { Value = message.Value + "-pong", Instance = "hub" });
        var first = RegisterHubResponder(responder, commandName, shared, handler);
        await first.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        (await HubRequestAsync(requester, commandName, shared, TimeSpan.FromSeconds(20))).Value.Should().Be("ping-pong");

        await first.DisposeAsync();
        await using var second = RegisterHubResponder(responder, commandName, shared, handler);
        await second.WaitUntilReadyAsync(TestContext.Current.CancellationToken);

        (await HubRequestAsync(requester, commandName, shared, TimeSpan.FromSeconds(20))).Value.Should().Be("ping-pong");
    }

    // ---- a generic response type (urn:message:Ns:Name[[Ns:Arg]]), as the platform's command responses are ----

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MassTransitRequester_GetsAGenericResponseOfTheCommandHost(bool shared)
    {
        var commandName = NewCommandName();
        var hub = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(hub, commandName, shared, async (message, respond) =>
            await respond(new InteropEnvelope<InteropPayload>
            {
                Payload = new InteropPayload { Value = message.Value + "-pong" }, Instance = "hub"
            }));
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var mt = await StartReplicaAsync("Requester", true);

        var response = await mt.RequestAsync<MethodTestRequest, InteropEnvelope<InteropPayload>>(commandName,
            new MethodTestRequest { Value = "ping" }, TimeSpan.FromSeconds(20), shared);

        response.Payload.Value.Should().Be("ping-pong");
        response.Instance.Should().Be("hub");
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubRequester_GetsAGenericResponseOfAMassTransitResponder(bool shared)
    {
        var commandName = NewCommandName();
        var mt = await StartReplicaAsync("Responder", false);
        await mt.RespondToCommandAsync<MethodTestRequest, InteropEnvelope<InteropPayload>>(commandName,
            message => Task.FromResult(new InteropEnvelope<InteropPayload>
            {
                Payload = new InteropPayload { Value = message.Value + "-pong" }, Instance = "mt"
            }), shared);
        var hub = await StartHubAsync("Requester");

        var response = await HubGenericRequestAsync(hub, commandName, shared, TimeSpan.FromSeconds(20));

        response.Payload.Value.Should().Be("ping-pong");
        response.Instance.Should().Be("mt");
    }

    [Fact]
    public void TheUrnOfAGenericResponse_IsTheMassTransitForm()
    {
        const string ns = "Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging";

        MessageNaming.GetUrnEntityName(typeof(InteropEnvelope<InteropPayload>))
            .Should().Be($"{ns}:InteropEnvelope[[{ns}:InteropPayload]]");
    }
}

/// <summary>A generic command response as the platform's responses are: a closed generic over a payload type.</summary>
public record InteropEnvelope<T>
{
    public T Payload { get; init; } = default!;
    public string Instance { get; init; } = null!;
}

public record InteropPayload
{
    public string Value { get; init; } = null!;
}
