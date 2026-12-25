using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     The automatic start of the service host starts the event host only; a command consumer takes commands only
///     after <see cref="IEventHubControl.StartAsync" />, which the services call after their own initialisation, as
///     with the MassTransit bus (AB#11755).
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class AutomaticStartTests(RabbitMqFixture rabbitMq) : IAsyncLifetime
{
    private readonly string _instancePrefix = $"autostart-{Guid.NewGuid():N}";
    private ServiceProvider? _provider;

    public ValueTask InitializeAsync() => ValueTask.CompletedTask;

    public async ValueTask DisposeAsync()
    {
        if (_provider != null)
        {
            try
            {
                await _provider.GetRequiredService<IEventHubControl>().StopAsync();
            }
            catch
            {
                // ignore
            }

            await _provider.DisposeAsync();
        }
    }

    [Fact]
    public async Task WithTheAutomaticStart_NoCommandIsConsumed_BeforeTheControlStart()
    {
        var commandName = $"octo::method::test::type::m-{Guid.NewGuid():N}";
        var queue = $"{_instancePrefix}-{commandName}";
        var services = new ServiceCollection();
        services.AddLogging();
        services.Configure<DistributionEventHubOptions>(o =>
        {
            o.InstancePrefix = _instancePrefix;
            o.BrokerHost = rabbitMq.Host;
            o.BrokerPort = (ushort)rabbitMq.Port;
            o.BrokerUser = rabbitMq.Username;
            o.BrokerPassword = rabbitMq.Password;
        });
        services.AddDistributionEventHub(config =>
        {
            config.UniqueServiceAddress = "AutoStartHost";
            config.AutomaticallyStartBusDuringStartup = true;
        });
        _provider = services.BuildServiceProvider();

        // The service host runs the hosted services: the automatic start.
        foreach (var hosted in _provider.GetServices<IHostedService>())
        {
            await hosted.StartAsync(TestContext.Current.CancellationToken);
        }

        var handle = _provider.GetRequiredService<IEventHubControl>()
            .RegisterCommandConsumer<MethodTestRequest>(commandName,
                async (message, _, respond) => await respond(new MethodTestResponse { Value = message.Value, Instance = "h" }),
                new CommandConsumerOptions { SuppressFaults = true });
        await Task.Delay(TimeSpan.FromSeconds(3), TestContext.Current.CancellationToken);

        (await ConsumerCountAsync(queue)).Should().BeNull("the command queue is not declared and nothing consumes it");

        await _provider.GetRequiredService<IEventHubControl>().StartAsync(TestContext.Current.CancellationToken);
        await handle.WaitUntilReadyAsync(TestContext.Current.CancellationToken);

        (await ConsumerCountAsync(queue)).Should().Be(1u);
        var response = await _provider.GetRequiredService<IDistributionEventHubService>()
            .GetCommandResponseAsync<MethodTestRequest, MethodTestResponse>(commandName,
                new MethodTestRequest { Value = "x" },
                new CommandSendOptions { Mandatory = true, Timeout = TimeSpan.FromSeconds(10) },
                TestContext.Current.CancellationToken);
        response.Value.Should().Be("x");
    }

    /// <summary>The consumer count of the queue; <c>null</c> when the queue does not exist.</summary>
    private async Task<uint?> ConsumerCountAsync(string queue)
    {
        await using var connection = await new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.Username, Password = rabbitMq.Password
        }.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel =
            await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        try
        {
            var ok = await channel.QueueDeclarePassiveAsync(queue, TestContext.Current.CancellationToken);
            return ok.ConsumerCount;
        }
        catch (OperationInterruptedException e) when (e.ShutdownReason?.ReplyCode == 404)
        {
            return null;
        }
    }
}
