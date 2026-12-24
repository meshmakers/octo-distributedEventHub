using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.RabbitMQ;
using Xunit;

namespace WolverineSpike;

/// <summary>MassTransit-side command consumer (real DEH topology) answering with the spike response.</summary>
public class MtImportCkConsumer : IDistributedConsumer<ImportCkCommandRequest>
{
    public Task ConsumeAsync(IDistributedContext<ImportCkCommandRequest> context) =>
        context.RespondAsync(new SpikeEchoResponse($"mt:{context.Message.CacheFileKey}"));
}

/// <summary>Wolverine handler with the custom MT reply (see MtReply).</summary>
public class WolverineImportCkCustomReplyHandler
{
    public static Task Handle(ImportCkCommandRequest command, Envelope envelope) =>
        MtReply.RespondAsync(envelope,
            "urn:message:Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands:SpikeEchoResponse",
            new SpikeEchoResponse($"wolverine-custom:{command.CacheFileKey}"));
}

/// <summary>Wolverine-side command handler: answers the sender (MassTransit request client) with the response.</summary>
public class WolverineImportCkHandler
{
    public static async Task Handle(ImportCkCommandRequest command, IMessageContext context) =>
        await context.RespondToSenderAsync(new SpikeEchoResponse($"wolverine:{command.CacheFileKey}"));
}

/// <summary>
///     Question 1, command with response (AddCommandClient-style request/response, 30 s timeout).
///     C1/C2: MassTransit client -> Wolverine consumer. C3: Wolverine client -> MassTransit consumer.
/// </summary>
[Trait("Category", "Spike")]
public class CommandInteropTests
{
    private const string CommandName = "octo::bot::import-ck";
    private static readonly TimeSpan CommandTimeout = TimeSpan.FromSeconds(30);

    private static void Rabbit(WolverineOptions opts, bool autoProvision)
    {
        var rabbit = opts.UseRabbitMq(f =>
        {
            f.HostName = Broker.Host;
            f.Port = Broker.Port;
            f.UserName = Broker.User;
            f.Password = Broker.Password;
        });
        if (autoProvision) rabbit.AutoProvision();
    }

    /// <summary>C1: shared topology (durable auto-delete queue bound to the stable ::send exchange), mandatory send.</summary>
    [Fact]
    public async Task C1_MassTransit_client_to_Wolverine_consumer_shared_topology()
    {
        var prefix = Broker.NewPrefix();
        var log = new TestLog();
        var queue = $"{prefix}-{CommandName}";
        var sendExchange = $"{queue}::send";

        // no AutoProvision: Wolverine would try to declare the MassTransit reply queue (exclusive) and get RESOURCE_LOCKED
        await RawTopology.ExchangeAsync(sendExchange, "fanout", true, false);
        await RawTopology.QueueBoundAsync(queue, true, true, sendExchange);

        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<WolverineImportCkHandler>();
            opts.Capture(log);
            Rabbit(opts, autoProvision: false);
            opts.ListenToRabbitQueue(queue)
                .UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization())
                .DefaultIncomingMessage<ImportCkCommandRequest>();
        }).StartAsync();

        var mt = await MtNode.StartAsync(prefix, "MtClient", _ => { }, _ => { });
        try
        {
            await Task.Delay(1000);
            var hub = mt.GetRequiredService<IDistributionEventHubService>();
            var response = await hub.GetCommandResponseAsync<ImportCkCommandRequest, SpikeEchoResponse>(
                CommandName, new ImportCkCommandRequest("t1", "key-1"),
                new CommandSendOptions { Mandatory = true, Timeout = CommandTimeout });
            response.Echo.Should().Be("wolverine:key-1");

            // mandatory send with NO queue bound is returned by the broker: this is the MassTransit client's own
            // behaviour (CommandNotRoutableException), independent of the consumer library
            var act = () => hub.GetCommandResponseAsync<ImportCkCommandRequest, SpikeEchoResponse>(
                "octo::bot::nobody-listens", new ImportCkCommandRequest("t1", "key-2"),
                new CommandSendOptions { Mandatory = true, Timeout = TimeSpan.FromSeconds(10) });
            (await act.Should().ThrowAsync<Exception>()).Which.GetType().Name.Should().Be("CommandNotRoutableException");
        }
        catch (Exception e)
        {
            throw new Exception(e.Message + " | log: " + log.Flush(), e);
        }
        finally
        {
            await MtNode.StopAsync(mt);
            await wolverine.StopAsync();
        }
    }

    /// <summary>C1b: same as C1 but with the custom reply code (requestId carried via MapTenantIdFrom).</summary>
    [Fact]
    public async Task C1b_MassTransit_client_to_Wolverine_consumer_with_custom_reply()
    {
        var prefix = Broker.NewPrefix();
        var log = new TestLog();
        var queue = $"{prefix}-{CommandName}";
        var sendExchange = $"{queue}::send";
        await RawTopology.ExchangeAsync(sendExchange, "fanout", true, false);
        await RawTopology.QueueBoundAsync(queue, true, true, sendExchange);

        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<WolverineImportCkCustomReplyHandler>();
            opts.Capture(log);
            Rabbit(opts, autoProvision: false);
            opts.ListenToRabbitQueue(queue)
                .UseMassTransitInterop(i =>
                {
                    i.UseSystemTextJsonForSerialization();
                    i.MapTenantIdFrom<ImportCkCommandRequest>(e => MtReply.Carry(e.RequestId, e.ResponseAddress));
                })
                .DefaultIncomingMessage<ImportCkCommandRequest>();
        }).StartAsync();

        var mt = await MtNode.StartAsync(prefix, "MtClient", _ => { }, _ => { });
        try
        {
            var hub = mt.GetRequiredService<IDistributionEventHubService>();
            var response = await hub.GetCommandResponseAsync<ImportCkCommandRequest, SpikeEchoResponse>(
                CommandName, new ImportCkCommandRequest("t1", "key-1b"),
                new CommandSendOptions { Mandatory = true, Timeout = TimeSpan.FromSeconds(10) });
            response.Echo.Should().Be("wolverine-custom:key-1b");
        }
        catch (Exception e)
        {
            throw new Exception(e.Message + " | log: " + log.Flush(), e);
        }
        finally
        {
            await MtNode.StopAsync(mt);
            await wolverine.StopAsync();
        }
    }

    /// <summary>C2: classic topology (temporary exchange, temporary queue) with ICommandClient and the 30 s timeout.</summary>
    [Fact]
    public async Task C2_MassTransit_ICommandClient_to_Wolverine_consumer_classic_topology()
    {
        var prefix = Broker.NewPrefix();
        var log = new TestLog();
        var queue = $"{prefix}-{CommandName}";

        // MassTransit's exchange:name?temporary=true -> fanout, non-durable, auto-delete. The queue cannot be
        // exclusive here: it is declared by the provisioning connection, Wolverine consumes on another one.
        await RawTopology.ExchangeAsync(queue, "fanout", false, true);
        await RawTopology.QueueBoundAsync(queue, false, true, queue);

        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<WolverineImportCkHandler>();
            opts.Capture(log);
            Rabbit(opts, autoProvision: false);
            opts.ListenToRabbitQueue(queue)
                .UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization())
                .DefaultIncomingMessage<ImportCkCommandRequest>();
        }).StartAsync();

        var mt = await MtNode.StartAsync(prefix, "MtClient", _ => { },
            c => c.AddCommandClient<ImportCkCommandRequest>(CommandName, CommandTimeout));
        try
        {
            using var scope = mt.CreateScope();
            var client = scope.ServiceProvider.GetRequiredService<ICommandClient<ImportCkCommandRequest>>();
            var response = await client.GetResponse<SpikeEchoResponse>(new ImportCkCommandRequest("t1", "key-3"));
            response.Echo.Should().Be("wolverine:key-3");
        }
        catch (Exception e)
        {
            throw new Exception(e.Message + " | log: " + log.Flush(), e);
        }
        finally
        {
            await MtNode.StopAsync(mt);
            await wolverine.StopAsync();
        }
    }

    /// <summary>C3: Wolverine client (InvokeAsync) -> MassTransit consumer (real shared command topology).</summary>
    [Fact]
    public async Task C3_Wolverine_client_to_MassTransit_consumer()
    {
        var prefix = Broker.NewPrefix();
        var log = new TestLog();
        var queue = $"{prefix}-{CommandName}";
        var sendExchange = $"{queue}::send";

        var mt = await MtNode.StartAsync(prefix, "MtConsumer", _ => { },
            c => c.AddCommandConsumer<MtImportCkConsumer, ImportCkCommandRequest>(CommandName,
                new CommandConsumerOptions()));

        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Capture(log);
            Rabbit(opts, autoProvision: true);
            opts.PublishMessage<ImportCkCommandRequest>().ToRabbitExchange(sendExchange)
                .UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization());
        }).StartAsync();

        try
        {
            await Task.Delay(1000);
            var bus = wolverine.Services.GetRequiredService<IMessageBus>();
            using var cts = new CancellationTokenSource(CommandTimeout);
            var response = await bus.InvokeAsync<SpikeEchoResponse>(new ImportCkCommandRequest("t1", "key-4"),
                cts.Token, CommandTimeout);
            response.Echo.Should().Be("mt:key-4");
        }
        catch (Exception e)
        {
            throw new Exception(e.Message + " | log: " + log.Flush(), e);
        }
        finally
        {
            await wolverine.StopAsync();
            await MtNode.StopAsync(mt);
        }
    }

    /// <summary>C3b: custom raw request client (requestId, responseAddress, mandatory) -> real MassTransit consumer.</summary>
    [Fact]
    public async Task C3b_Custom_request_client_to_MassTransit_consumer_with_mandatory()
    {
        var prefix = Broker.NewPrefix();
        var queue = $"{prefix}-{CommandName}";
        var sendExchange = $"{queue}::send";
        const string ns = "urn:message:Meshmakers.Octo.Services.Contracts.DistributionEventHub.Commands:";
        var mt = await MtNode.StartAsync(prefix, "MtConsumer", _ => { },
            c => c.AddCommandConsumer<MtImportCkConsumer, ImportCkCommandRequest>(CommandName,
                new CommandConsumerOptions()));
        await using var client = await RawMtRequestClient.CreateAsync();
        try
        {
            var reply = await client.RequestAsync(sendExchange, ns + "ImportCkCommandRequest",
                new { tenantId = "t1", cacheFileKey = "key-3b" }, ns + "SpikeEchoResponse",
                mandatory: true, TimeSpan.FromSeconds(10));
            reply.GetProperty("message").GetProperty("echo").GetString().Should().Be("mt:key-3b");

            await RawTopology.ExchangeAsync($"{prefix}-nobody::send", "fanout", true, false);
            var act = () => client.RequestAsync($"{prefix}-nobody::send", ns + "ImportCkCommandRequest",
                new { }, ns + "SpikeEchoResponse", mandatory: true, TimeSpan.FromSeconds(3));
            (await act.Should().ThrowAsync<Exception>()).Which.Message.Should().Contain("NO_ROUTE");
        }
        finally
        {
            await MtNode.StopAsync(mt);
        }
    }
}
