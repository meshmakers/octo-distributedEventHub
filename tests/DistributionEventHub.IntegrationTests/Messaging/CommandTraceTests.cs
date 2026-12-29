using System.Diagnostics;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     AB#11755, decision A: a command is one trace from the caller to the handler, between two replicas of this library
///     and between a replica of MassTransit 8.5.12 and one of this library in both directions (the hub writes and reads
///     <c>MT-Activity-Id</c> like MassTransit did).
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class CommandTraceTests(RabbitMqFixture rabbitMq) : IAsyncLifetime
{
    private const string HubSource = "Meshmakers.Octo.DistributionEventHub";
    private const string MassTransitSource = "MassTransit";
    private const string CallerSource = "test.command.trace.caller";

    private static readonly CommandConsumerOptions Shared = new();

    private readonly List<ServiceProvider> _providers = [];
    private readonly List<MassTransitReplica> _replicas = [];
    private readonly List<Activity> _started = [];
    private readonly string _prefix = $"cmdtrace-{Guid.NewGuid():N}";
    private readonly ActivitySource _caller = new(CallerSource);
    private ActivityListener? _listener;

    public ValueTask InitializeAsync()
    {
        _listener = new ActivityListener
        {
            ShouldListenTo = source => source.Name is HubSource or MassTransitSource or CallerSource,
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStarted = activity =>
            {
                lock (_started)
                {
                    _started.Add(activity);
                }
            }
        };
        ActivitySource.AddActivityListener(_listener);
        return ValueTask.CompletedTask;
    }

    public async ValueTask DisposeAsync()
    {
        _listener?.Dispose();
        _caller.Dispose();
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

    private static string NewCommandName() => $"octo::method::test::type::t-{Guid.NewGuid():N}";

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

    /// <summary>The spans from <paramref name="leaf" /> up to the root of its trace, by parent span id (a remote parent has no Parent).</summary>
    private List<Activity> Ancestry(Activity leaf)
    {
        Dictionary<string, Activity> bySpanId;
        lock (_started)
        {
            bySpanId = _started.Where(a => a.TraceId == leaf.TraceId).ToDictionary(a => a.SpanId.ToString());
        }

        var chain = new List<Activity> { leaf };
        var cursor = leaf;
        while (cursor.ParentSpanId != default && bySpanId.TryGetValue(cursor.ParentSpanId.ToString(), out var parent))
        {
            chain.Add(parent);
            cursor = parent;
        }

        return chain;
    }

    private static EndpointHandle RegisterHubResponder(ServiceProvider hub, string commandName, bool shared,
        ExecuteCommandHandler<MethodTestRequest> handler) =>
        shared
            ? hub.GetRequiredService<IEventHubControl>().RegisterCommandConsumer(commandName, handler, Shared)
            : hub.GetRequiredService<IEventHubControl>().RegisterCommandConsumer(commandName, handler);

    private static Task<MethodTestResponse> HubRequestAsync(ServiceProvider hub, string commandName, bool shared) =>
        shared
            ? hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, MethodTestResponse>(commandName,
                    new MethodTestRequest { Value = "ping" },
                    new CommandSendOptions { Timeout = TimeSpan.FromSeconds(20) }, TestContext.Current.CancellationToken)
            : hub.GetRequiredService<IDistributionEventHubService>()
                .GetCommandResponseAsync<MethodTestRequest, MethodTestResponse>(commandName,
                    new MethodTestRequest { Value = "ping" }, TestContext.Current.CancellationToken,
                    TimeSpan.FromSeconds(20));

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubToHub_IsOneTrace_CallerSendSpanProcessSpan(bool shared)
    {
        var commandName = NewCommandName();
        Activity? atEntry = null;
        var responder = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(responder, commandName, shared, async (message, respond) =>
        {
            atEntry = Activity.Current;
            await respond(new MethodTestResponse { Value = message.Value + "-pong", Instance = "hub" });
        });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var requester = await StartHubAsync("Requester");

        using var caller = _caller.StartActivity("caller", ActivityKind.Server)!;
        var response = await HubRequestAsync(requester, commandName, shared);
        response.Value.Should().Be("ping-pong");

        atEntry.Should().NotBeNull("the handler runs inside the process span");
        atEntry!.TraceId.Should().Be(caller.TraceId);
        var chain = Ancestry(atEntry);
        chain.Select(a => (a.Source.Name, a.Kind)).Should().Equal(
            (HubSource, ActivityKind.Consumer), (HubSource, ActivityKind.Producer), (CallerSource, ActivityKind.Server));
        chain[2].SpanId.Should().Be(caller.SpanId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task MassTransitReplicaToHub_IsOneTrace(bool shared)
    {
        var commandName = NewCommandName();
        Activity? atEntry = null;
        var responder = await StartHubAsync("Responder");
        await using var handle = RegisterHubResponder(responder, commandName, shared, async (message, respond) =>
        {
            atEntry = Activity.Current;
            await respond(new MethodTestResponse { Value = message.Value + "-pong", Instance = "hub" });
        });
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);
        var mt = await StartReplicaAsync("Requester", true);

        using var caller = _caller.StartActivity("caller", ActivityKind.Server)!;
        var response = await mt.RequestAsync<MethodTestRequest, MethodTestResponse>(commandName,
            new MethodTestRequest { Value = "ping" }, TimeSpan.FromSeconds(20), shared);
        response.Value.Should().Be("ping-pong");

        atEntry.Should().NotBeNull();
        atEntry!.TraceId.Should().Be(caller.TraceId);
        atEntry.Source.Name.Should().Be(HubSource);
        var chain = Ancestry(atEntry);
        chain.Should().Contain(a => a.Source.Name == MassTransitSource && a.Kind == ActivityKind.Producer,
            "the process span of the hub descends from MassTransit's send span");
        chain[^1].SpanId.Should().Be(caller.SpanId);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HubToMassTransitReplica_IsOneTrace(bool shared)
    {
        var commandName = NewCommandName();
        Activity? atEntry = null;
        var mt = await StartReplicaAsync("Responder", false);
        await mt.RespondToCommandAsync<MethodTestRequest, MethodTestResponse>(commandName, message =>
        {
            atEntry = Activity.Current;
            return Task.FromResult(new MethodTestResponse { Value = message.Value + "-pong", Instance = "mt" });
        }, shared);
        var requester = await StartHubAsync("Requester");

        using var caller = _caller.StartActivity("caller", ActivityKind.Server)!;
        var response = await HubRequestAsync(requester, commandName, shared);
        response.Value.Should().Be("ping-pong");

        atEntry.Should().NotBeNull();
        atEntry!.TraceId.Should().Be(caller.TraceId);
        atEntry.Source.Name.Should().Be(MassTransitSource);
        var chain = Ancestry(atEntry);
        chain.Should().Contain(a => a.Source.Name == HubSource && a.Kind == ActivityKind.Producer,
            "MassTransit's spans of the request descend from the hub's send span");
        chain[^1].SpanId.Should().Be(caller.SpanId);
    }
}
