using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Consumers;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Meshmakers.Octo.Services.Contracts.DistributionEventHub.Messages;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;
using Wolverine.RabbitMQ;
using Xunit;

namespace WolverineSpike;

public class MtPosCreateTenantConsumer(Sink<PosCreateTenant> sink) : IDistributedConsumer<PosCreateTenant>
{
    public Task ConsumeAsync(IDistributedContext<PosCreateTenant> context)
    {
        sink.Add(context.Message);
        return Task.CompletedTask;
    }
}

public class WolverinePosCreateTenantHandler(Sink<PosCreateTenant> sink)
{
    public void Handle(PosCreateTenant message) => sink.Add(message);
}

/// <summary>
///     Question 1, broadcast event: tenant lifecycle event in both directions. MassTransit side = real
///     DistributionEventHub (prefix, PrefixEntityNameFormatter, temporary service queue).
/// </summary>
[Trait("Category", "Spike")]
public class BroadcastInteropTests
{
    private const string MessageExchangeSuffix =
        "Meshmakers.Octo.Services.Contracts.DistributionEventHub.Messages:PosCreateTenant";

    [Fact]
    public async Task MassTransit_to_Wolverine_and_Wolverine_to_MassTransit()
    {
        var prefix = Broker.NewPrefix();
        // MassTransit names the message exchange {prefix}-{namespace}:{type} (PrefixEntityNameFormatter)
        var exchange = $"{prefix}-{MessageExchangeSuffix}";

        var mtSink = new Sink<PosCreateTenant>();
        var woSink = new Sink<PosCreateTenant>();

        var mt = await MtNode.StartAsync(prefix, "MtService",
            s => s.AddSingleton(mtSink),
            c => c.AddBroadcastEventConsumer<MtPosCreateTenantConsumer, PosCreateTenant>());

        using var wolverine = await Host.CreateDefaultBuilder().UseWolverine(opts =>
        {
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<WolverinePosCreateTenantHandler>();
            opts.Services.AddSingleton(woSink);

            opts.UseRabbitMq(f =>
            {
                f.HostName = Broker.Host;
                f.Port = Broker.Port;
                f.UserName = Broker.User;
                f.Password = Broker.Password;
            }).AutoProvision()
                // same arguments as MassTransit: fanout, durable, not auto-delete
                .DeclareExchange(exchange, e =>
                {
                    e.ExchangeType = ExchangeType.Fanout;
                    e.IsDurable = true;
                    e.AutoDelete = false;
                });

            // same shape as DEH: temporary service queue {prefix}-octo::service::{address}-{instance}
            opts.ListenToRabbitQueue($"{prefix}-octo::service::WolverineService-{Guid.NewGuid():N}", q =>
                {
                    q.IsDurable = false;
                    q.AutoDelete = true;
                    q.IsExclusive = true;
                    q.BindExchange(exchange);
                })
                .UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization())
                .DefaultIncomingMessage<PosCreateTenant>();

            opts.PublishMessage<PosCreateTenant>().ToRabbitExchange(exchange)
                .UseMassTransitInterop(i => i.UseSystemTextJsonForSerialization());
        }).StartAsync();

        try
        {
            await Task.Delay(1500);

            // MassTransit -> Wolverine
            var hub = mt.GetRequiredService<IDistributionEventHubService>();
            var fromMt = new PosCreateTenant("tenant-mt", Guid.NewGuid(), DateTime.UtcNow);
            await hub.PublishAsync(fromMt);
            var gotByWolverine = await woSink.WaitAsync(m => m.TenantId == "tenant-mt", TimeSpan.FromSeconds(10));
            gotByWolverine.CorrelationId.Should().Be(fromMt.CorrelationId);

            // Wolverine -> MassTransit
            var fromWolverine = new PosCreateTenant("tenant-wolverine", Guid.NewGuid(), DateTime.UtcNow);
            await wolverine.Services.GetRequiredService<IMessageBus>().PublishAsync(fromWolverine);
            var gotByMt = await mtSink.WaitAsync(m => m.TenantId == "tenant-wolverine", TimeSpan.FromSeconds(10));
            gotByMt.CorrelationId.Should().Be(fromWolverine.CorrelationId);
        }
        finally
        {
            await wolverine.StopAsync();
            await MtNode.StopAsync(mt);
        }
    }
}
