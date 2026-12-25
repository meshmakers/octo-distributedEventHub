using System.Text;
using System.Text.Json;
using FluentAssertions;
using Meshmakers.Octo.Common.DistributionEventHub.Configuration.Options;
using Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Fixtures;
using Meshmakers.Octo.Common.DistributionEventHub.Services;
using Microsoft.Extensions.DependencyInjection;
using RabbitMQ.Client;
using Xunit;

namespace Meshmakers.Octo.Common.DistributionEventHub.IntegrationTests.Messaging;

/// <summary>
///     What the Wolverine event host puts on the wire: the MassTransit envelope that instances of earlier versions
///     (MassTransit receive endpoints on the same broker) read.
/// </summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class WireFormatTests(RabbitMqFixture rabbitMq)
{
    [Fact]
    public async Task PublishedEvent_IsAMassTransitEnvelope()
    {
        var prefix = $"wire-{Guid.NewGuid():N}";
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
            config.UniqueServiceAddress = "WireFormat";
            config.AutomaticallyStartBusDuringStartup = false;
        });
        await using var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(TestContext.Current.CancellationToken);

        var exchange = $"{prefix}-{typeof(WireMessage).Namespace}:{nameof(WireMessage)}";
        var factory = new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.Username, Password = rabbitMq.Password
        };
        await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        await channel.ExchangeDeclareAsync(exchange, "fanout", true, false,
            cancellationToken: TestContext.Current.CancellationToken);
        await channel.QueueDeclareAsync(exchange + "-tap", false, false, true,
            cancellationToken: TestContext.Current.CancellationToken);
        await channel.QueueBindAsync(exchange + "-tap", exchange, string.Empty,
            cancellationToken: TestContext.Current.CancellationToken);

        try
        {
            await provider.GetRequiredService<IDistributionEventHubService>()
                .PublishAsync(new WireMessage { Value = "wire" }, TestContext.Current.CancellationToken);

            var result = await channel.BasicGetAsync(exchange + "-tap", true, TestContext.Current.CancellationToken);
            result.Should().NotBeNull();
            TestContext.Current.TestOutputHelper?.WriteLine("content-type: " + result!.BasicProperties.ContentType);
            var body = Encoding.UTF8.GetString(result!.Body.ToArray());
            TestContext.Current.TestOutputHelper?.WriteLine(body);

            result.BasicProperties.ContentType.Should().Be("application/vnd.masstransit+json");
            using var document = JsonDocument.Parse(body);
            var root = document.RootElement;
            root.GetProperty("messageType")[0].GetString().Should()
                .Be($"urn:message:{typeof(WireMessage).Namespace}:{nameof(WireMessage)}");
            root.GetProperty("message").GetProperty("value").GetString().Should().Be("wire");
        }
        finally
        {
            await control.StopAsync(TestContext.Current.CancellationToken);
        }
    }
}

/// <summary>The same envelope on a topic exchange, with the routing key.</summary>
[Collection("RabbitMQ")]
[Trait("Category", "Integration")]
public class TopicWireFormatTests(RabbitMqFixture rabbitMq)
{
    [Fact]
    public async Task TopicEvent_IsAMassTransitEnvelopeWithItsRoutingKey()
    {
        var prefix = $"wire-{Guid.NewGuid():N}";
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
            config.UniqueServiceAddress = "WireFormat";
            config.AutomaticallyStartBusDuringStartup = false;
        });
        await using var provider = services.BuildServiceProvider();
        var control = provider.GetRequiredService<IEventHubControl>();
        await control.StartAsync(TestContext.Current.CancellationToken);

        var exchange = $"{prefix}-wire-topic";
        var factory = new ConnectionFactory
        {
            HostName = rabbitMq.Host, Port = rabbitMq.Port, UserName = rabbitMq.Username, Password = rabbitMq.Password
        };
        await using var connection = await factory.CreateConnectionAsync(TestContext.Current.CancellationToken);
        await using var channel = await connection.CreateChannelAsync(cancellationToken: TestContext.Current.CancellationToken);
        await channel.ExchangeDeclareAsync(exchange, "topic", true, false,
            cancellationToken: TestContext.Current.CancellationToken);
        await channel.QueueDeclareAsync(exchange + "-tap", false, false, true,
            cancellationToken: TestContext.Current.CancellationToken);
        await channel.QueueBindAsync(exchange + "-tap", exchange, "tenant.#",
            cancellationToken: TestContext.Current.CancellationToken);

        try
        {
            await provider.GetRequiredService<IDistributionEventHubService>().SendToExchangeAsync("wire-topic",
                "tenant.created", new WireMessage { Value = "wire" }, TestContext.Current.CancellationToken);

            var result = await channel.BasicGetAsync(exchange + "-tap", true, TestContext.Current.CancellationToken);
            result.Should().NotBeNull("the message arrives on the topic exchange with its routing key");
            var body = Encoding.UTF8.GetString(result!.Body.ToArray());
            TestContext.Current.TestOutputHelper?.WriteLine("topic: " + result.RoutingKey + " " +
                                                           result.BasicProperties.ContentType + " " + body);
            result.RoutingKey.Should().Be("tenant.created");
            result.BasicProperties.ContentType.Should().Be("application/vnd.masstransit+json");
            using var document = JsonDocument.Parse(body);
            document.RootElement.GetProperty("messageType")[0].GetString().Should()
                .Be($"urn:message:{typeof(WireMessage).Namespace}:{nameof(WireMessage)}");
        }
        finally
        {
            await control.StopAsync(TestContext.Current.CancellationToken);
        }
    }
}

public record WireMessage
{
    public string Value { get; init; } = null!;
}
